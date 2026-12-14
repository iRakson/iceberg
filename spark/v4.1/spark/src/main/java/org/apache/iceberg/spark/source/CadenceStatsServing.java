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
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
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
 */
final class CadenceStatsServing {
  private static final Logger LOG = LoggerFactory.getLogger(CadenceStatsServing.class);

  private CadenceStatsServing() {}

  static Map<NamedReference, ColumnStatistics> columnStats(
      Table table, Snapshot snapshot, Schema readSchema, long scanRows, int maxSnapshotLag) {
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
        return toSpark(table, readSchema, summary, scanRows, boundsValid);
      }

      String operation = current.operation();
      if (DataOperations.APPEND.equals(operation)) {
        boundsValid = false;
      } else if (!DataOperations.REPLACE.equals(operation)) {
        return Collections.emptyMap();
      }

      current = current.parentId() != null ? table.snapshot(current.parentId()) : null;
    }

    return Collections.emptyMap();
  }

  private static Map<NamedReference, ColumnStatistics> toSpark(
      Table table,
      Schema readSchema,
      CadenceStatsFiles.Summary summary,
      long scanRows,
      boolean boundsValid) {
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
                ? withCounts(field, distinct, counts, summary.rowCount(), scanRows, boundsValid)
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
      boolean boundsValid) {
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
    if (boundsValid && counts.lower() != null && counts.upper() != null) {
      min = toCatalyst(field.type(), counts.lower());
      max = toCatalyst(field.type(), counts.upper());
    }

    return new SparkColumnStatistics(
        distinct, min, max, scale(counts.nullCount(), statsRows, scanRows), avgLen, maxLen, null);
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
