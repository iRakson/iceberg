/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.source;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.StringType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Serves table statistics files (Cadence's and other engines') to Spark as column statistics
 * (design v2, section 10.3).
 *
 * <p>Statistics come from the scanned snapshot's statistics file when it has a valid one. Otherwise
 * from the nearest ancestor's, as long as every snapshot in between is an append or a compaction
 * and the ancestor is at most {@code maxSnapshotLag} snapshots back: appended rows can only add
 * distinct values, so the ancestor's NDV is still a usable (low) estimate. Bounds are served only
 * when no append happened since, because rows outside stale bounds would be estimated as filtered
 * out.
 *
 * <p>Statistics describe the table; the scan may read fewer rows (pushed filters, pruned
 * partitions). Null counts are scaled to the scan's row count and NDV is capped by it.
 *
 * <p>For join estimation, the same statistics file also serves the distinct counts of its column
 * groups and, on request, the theta sketch of a column or column group (see {@link Served}).
 */
final class CadenceStatsServing {
  private static final Logger LOG = LoggerFactory.getLogger(CadenceStatsServing.class);

  private CadenceStatsServing() {}

  /** What a scan of {@code snapshot} is served; {@link Served#NONE} if there are no statistics. */
  static Served serve(
      Table table, Snapshot snapshot, Schema readSchema, long scanRows, int maxSnapshotLag) {
    return serve(table, snapshot, readSchema, scanRows, maxSnapshotLag, Map.of());
  }

  /**
   * As above, for a scan that knows the bounds and null counts of the files it reads ({@code
   * scanBounds}, by field id): they are served in place of the table's.
   */
  static Served serve(
      Table table,
      Snapshot snapshot,
      Schema readSchema,
      long scanRows,
      int maxSnapshotLag,
      Map<Integer, CadenceScanBounds.Range> scanBounds) {
    boolean boundsValid = true;
    Snapshot current = snapshot;
    for (int lag = 0; current != null && lag <= maxSnapshotLag; lag += 1) {
      Optional<StatisticsFile> file = CadenceStatsFiles.fileFor(table, current);
      if (file.isPresent() && CadenceStatsFiles.isValid(current, file.get())) {
        LOG.debug(
            "Using statistics of snapshot {} for table {} snapshot {} ({} snapshot(s) back)",
            current.snapshotId(),
            table.name(),
            snapshot.snapshotId(),
            lag);
        CadenceStatsFiles.Summary summary =
            CadenceStatsFiles.loadSummary(table, current, file.get());
        return new Served(
            toSpark(table, readSchema, summary, scanRows, boundsValid, scanBounds),
            groupDistinctCounts(table, summary, scanRows),
            table,
            file.get());
      }

      String operation = current.operation();
      if (DataOperations.APPEND.equals(operation)) {
        boundsValid = false;
      } else if (!DataOperations.REPLACE.equals(operation)) {
        return Served.NONE;
      }

      current = current.parentId() != null ? table.snapshot(current.parentId()) : null;
    }

    return Served.NONE;
  }

  /**
   * The statistics served to one scan: column statistics, the distinct counts of column groups, and
   * the theta sketches behind both, which are read from the statistics file only when asked for.
   */
  static final class Served {
    static final Served NONE =
        new Served(Collections.emptyMap(), Collections.emptyMap(), null, null);

    private final Map<NamedReference, ColumnStatistics> columnStats;
    private final Map<List<String>, Long> groupDistinctCounts;
    private final Table table;
    private final StatisticsFile file;

    private Served(
        Map<NamedReference, ColumnStatistics> columnStats,
        Map<List<String>, Long> groupDistinctCounts,
        Table table,
        StatisticsFile file) {
      this.columnStats = columnStats;
      this.groupDistinctCounts = Collections.unmodifiableMap(groupDistinctCounts);
      this.table = table;
      this.file = file;
    }

    Map<NamedReference, ColumnStatistics> columnStats() {
      return columnStats;
    }

    /** Distinct value tuples of each column group, by the group's column names in its order. */
    Map<List<String>, Long> groupDistinctCounts() {
      return groupDistinctCounts;
    }

    /**
     * The compact theta sketch of a top-level column (one name) or of the column group with exactly
     * these columns in this order, matching names case-insensitively; null if there is none. Reads
     * the statistics file.
     */
    byte[] keySketch(List<String> columnNames) {
      if (file == null || columnNames.isEmpty()) {
        return null;
      }

      List<Integer> fieldIds = Lists.newArrayList();
      for (String name : columnNames) {
        Types.NestedField field =
            name == null ? null : table.schema().caseInsensitiveFindField(name);
        // a nested field's dotted name is not a top-level column
        if (field == null || table.schema().asStruct().field(field.fieldId()) == null) {
          return null;
        }

        fieldIds.add(field.fieldId());
      }

      return CadenceStatsFiles.loadSketch(table, file, fieldIds);
    }
  }

  private static Map<List<String>, Long> groupDistinctCounts(
      Table table, CadenceStatsFiles.Summary summary, long scanRows) {
    Map<List<String>, Long> result = Maps.newHashMap();
    summary
        .groupNdvs()
        .forEach(
            (fieldIds, ndv) -> {
              ImmutableList.Builder<String> names = ImmutableList.builder();
              for (int fieldId : fieldIds) {
                Types.NestedField field = table.schema().asStruct().field(fieldId);
                if (field == null) {
                  // a column of the group was dropped
                  return;
                }

                names.add(field.name());
              }

              result.put(names.build(), Math.min(ndv, scanRows));
            });
    return result;
  }

  private static Map<NamedReference, ColumnStatistics> toSpark(
      Table table,
      Schema readSchema,
      CadenceStatsFiles.Summary summary,
      long scanRows,
      boolean boundsValid,
      Map<Integer, CadenceScanBounds.Range> scanBounds) {
    Map<NamedReference, ColumnStatistics> result = Maps.newHashMap();
    for (Types.NestedField field : readSchema.columns()) {
      Long ndv = summary.ndvs().get(field.fieldId());
      CadenceColumnStats counts = summary.counts().get(field.fieldId());
      String name = table.schema().findColumnName(field.fieldId());
      if ((ndv != null || counts != null) && name != null) {
        Long distinct = ndv != null ? Math.min(ndv, scanRows) : null;
        // theta sketches skip empty strings and binaries: a column with non-null values has at
        // least one distinct value (Spark's filter estimation divides by the distinct count)
        if (distinct != null && distinct == 0 && scanRows > 0) {
          if (counts != null && counts.nonNullCount() > 0) {
            distinct = 1L;
          }
        }

        result.put(
            FieldReference.column(name),
            counts != null
                ? withCounts(
                    field,
                    distinct,
                    counts,
                    summary.rowCount(),
                    scanRows,
                    boundsValid,
                    scanBounds.get(field.fieldId()))
                : new SparkColumnStatistics(distinct, null, null, null, null, null, null));
      }
    }

    return result;
  }

  private static ColumnStatistics withCounts(
      Types.NestedField field,
      Long distinct,
      CadenceColumnStats counts,
      long statsRows,
      long scanRows,
      boolean boundsValid,
      CadenceScanBounds.Range scanRange) {
    DataType sparkType = SparkSchemaUtil.convert(field.type());
    Long avgLen = null;
    Long maxLen = null;
    if (!(sparkType instanceof StringType || sparkType instanceof BinaryType)) {
      avgLen = (long) sparkType.defaultSize();
      maxLen = avgLen;
    } else if (counts.nonNullCount() > 0) {
      avgLen = (counts.sumLen() + counts.nonNullCount() - 1) / counts.nonNullCount();
      maxLen = counts.maxLen();
    }

    Object min = null;
    Object max = null;
    if (scanRange != null) {
      // the files the scan reads: within the table's bounds, and valid after appends too
      min = toCatalyst(field.type(), scanRange.lower());
      max = toCatalyst(field.type(), scanRange.upper());
    } else if (boundsValid && counts.lower() != null && counts.upper() != null) {
      min = toCatalyst(field.type(), counts.lower());
      max = toCatalyst(field.type(), counts.upper());
    }

    long nullCount =
        scanRange != null && scanRange.nullCount() != null
            ? scanRange.nullCount()
            : scale(counts.nullCount(), statsRows, scanRows);
    return new SparkColumnStatistics(distinct, min, max, nullCount, avgLen, maxLen, null);
  }

  private static long scale(long count, long statsRows, long scanRows) {
    // Long.MAX_VALUE: the scan's row count is unknown
    if (statsRows <= 0 || statsRows == scanRows || scanRows == Long.MAX_VALUE) {
      return count;
    }

    return Math.round((double) count * scanRows / statsRows);
  }

  /** Converts a bound to Spark's internal representation of the column's type, or null. */
  static Object toCatalyst(Type type, byte[] bound) {
    Object value = Conversions.fromByteBuffer(type, ByteBuffer.wrap(bound));
    switch (type.typeId()) {
      case BOOLEAN:
      case INTEGER:
      case DATE:
      case LONG:
      case TIMESTAMP:
      case FLOAT:
      case DOUBLE:
        return value;
      case DECIMAL:
        Types.DecimalType decimal = (Types.DecimalType) type;
        return Decimal.apply((BigDecimal) value, decimal.precision(), decimal.scale());
      default:
        return null;
    }
  }
}
