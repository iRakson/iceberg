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

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;

/**
 * The bounds and null counts of the columns of the files a scan reads, from the files' metrics.
 *
 * <p>Table statistics describe all rows of a table. When filters pruned the files of a scan, the
 * values the scan reads often span a small part of the table's range: one day of a timestamp, the
 * ids that existed by then. Spark estimates the remaining filters and joins from the bounds it is
 * told, so it is told those of the files that are left.
 */
final class CadenceScanBounds {
  // Scans of more files keep the table's bounds: this runs while a query is planned.
  static final int MAX_FILES = 100_000;

  private CadenceScanBounds() {}

  /** What the files of a scan hold of one column. */
  static final class Range {
    private final byte[] lower;
    private final byte[] upper;
    private final Long nullCount;

    Range(byte[] lower, byte[] upper, Long nullCount) {
      this.lower = lower;
      this.upper = upper;
      this.nullCount = nullCount;
    }

    /** A lower bound of the values, as a single-value serialization of the column's type. */
    byte[] lower() {
      return lower;
    }

    byte[] upper() {
      return upper;
    }

    /** The number of null values, or null if a file does not tell. */
    Long nullCount() {
      return nullCount;
    }
  }

  private static final class Acc {
    private final Type.PrimitiveType type;
    private final Comparator<Object> comparator;
    private Object lower = null;
    private Object upper = null;
    private boolean valid = true;
    private long nulls = 0L;
    private boolean nullsKnown = true;

    Acc(Type.PrimitiveType type) {
      this.type = type;
      this.comparator = Comparators.forType(type);
    }
  }

  /**
   * The ranges of the columns of {@code readSchema} over the files of {@code groups}, by field id.
   * A column is left out when a file with values of it has no bounds for it, as are all columns
   * when the tasks were planned without column metrics.
   */
  static Map<Integer, Range> of(Schema readSchema, List<? extends ScanTaskGroup<?>> groups) {
    Map<Integer, Acc> accs = Maps.newHashMap();
    for (Types.NestedField field : readSchema.columns()) {
      if (supported(field.type())) {
        accs.put(field.fieldId(), new Acc(field.type().asPrimitiveType()));
      }
    }

    if (accs.isEmpty()) {
      return Map.of();
    }

    Set<String> seen = Sets.newHashSet();
    for (ScanTaskGroup<?> group : groups) {
      for (ScanTask task : group.tasks()) {
        if (!task.isFileScanTask()) {
          return Map.of();
        }

        ContentFile<?> file = task.asFileScanTask().file();
        // a file is split into several tasks
        if (seen.add(file.location())) {
          if (seen.size() > MAX_FILES || file.lowerBounds() == null || file.upperBounds() == null) {
            return Map.of();
          }

          accs.forEach((fieldId, acc) -> add(acc, fieldId, file));
        }
      }
    }

    Map<Integer, Range> result = Maps.newHashMap();
    accs.forEach(
        (fieldId, acc) -> {
          if (acc.valid && acc.lower != null && acc.upper != null) {
            result.put(
                fieldId,
                new Range(
                    ByteBuffers.toByteArray(Conversions.toByteBuffer(acc.type, acc.lower)),
                    ByteBuffers.toByteArray(Conversions.toByteBuffer(acc.type, acc.upper)),
                    acc.nullsKnown ? acc.nulls : null));
          }
        });
    return result;
  }

  private static void add(Acc acc, int fieldId, ContentFile<?> file) {
    Long values = file.valueCounts() != null ? file.valueCounts().get(fieldId) : null;
    Long nulls = file.nullValueCounts() != null ? file.nullValueCounts().get(fieldId) : null;
    if (nulls != null) {
      acc.nulls += nulls;
    } else {
      acc.nullsKnown = false;
    }

    ByteBuffer lower = file.lowerBounds().get(fieldId);
    ByteBuffer upper = file.upperBounds().get(fieldId);
    if (lower == null || upper == null) {
      // no bounds: the file must be known to hold no value of the column
      boolean noValues =
          file.recordCount() == 0 || (values != null && nulls != null && values.equals(nulls));
      if (!noValues) {
        acc.valid = false;
      }
    } else if (acc.valid) {
      Object low = Conversions.fromByteBuffer(acc.type, lower);
      Object high = Conversions.fromByteBuffer(acc.type, upper);
      if (acc.lower == null || acc.comparator.compare(low, acc.lower) < 0) {
        acc.lower = low;
      }

      if (acc.upper == null || acc.comparator.compare(high, acc.upper) > 0) {
        acc.upper = high;
      }
    }
  }

  // the types whose bounds Spark is told (CadenceStatsServing.toCatalyst)
  private static boolean supported(Type type) {
    switch (type.typeId()) {
      case BOOLEAN:
      case INTEGER:
      case DATE:
      case LONG:
      case TIMESTAMP:
      case FLOAT:
      case DOUBLE:
      case DECIMAL:
        return true;
      default:
        return false;
    }
  }
}
