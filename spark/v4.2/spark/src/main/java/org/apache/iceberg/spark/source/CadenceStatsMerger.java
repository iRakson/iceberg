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
import java.util.stream.Collectors;
import org.apache.datasketches.memory.Memory;
import org.apache.datasketches.theta.CompactSketch;
import org.apache.datasketches.theta.SetOperation;
import org.apache.datasketches.theta.Union;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * Combines Cadence statistics of disjoint sets of rows: sums counts, widens bounds, unions
 * sketches.
 */
final class CadenceStatsMerger {
  private static final int MIN_LG_K = 4;

  private CadenceStatsMerger() {}

  /**
   * Combines statistics of disjoint sets of rows, for example the tasks of one write, or a table
   * and the rows appended to it.
   *
   * <p>Only columns every input has survive, and only the parts every input has: a column one input
   * lacks would describe only some of the rows. Columns no longer in {@code schema} are dropped.
   */
  static CadenceTableStats combine(List<CadenceTableStats> inputs, Schema schema, int lgK) {
    Preconditions.checkArgument(!inputs.isEmpty(), "Cannot combine no statistics");
    Set<Integer> fieldIds = Sets.newHashSet(inputs.get(0).columns().keySet());
    inputs.forEach(input -> fieldIds.retainAll(input.columns().keySet()));

    Map<Integer, CadenceColumnStats> columns = Maps.newHashMap();
    for (int fieldId : fieldIds) {
      Types.NestedField field = schema.findField(fieldId);
      if (field != null && field.type().isPrimitiveType()) {
        List<CadenceColumnStats> parts =
            inputs.stream().map(input -> input.columns().get(fieldId)).collect(Collectors.toList());
        CadenceColumnStats combined = combineColumn(fieldId, field.type(), parts, lgK);
        if (combined != null) {
          columns.put(fieldId, combined);
        }
      }
    }

    long rowCount = inputs.stream().mapToLong(CadenceTableStats::rowCount).sum();
    return new CadenceTableStats(rowCount, columns, combineGroups(inputs, schema, lgK));
  }

  /**
   * Statistics of what is left of {@code stats} after {@code removedRows} of its rows are gone,
   * without knowing which: the row count is exact, null counts and lengths are scaled to the rows
   * that remain, and sketches and bounds are kept, so distinct counts can only be too high and
   * bounds too wide.
   */
  static CadenceTableStats afterRemoving(CadenceTableStats stats, long removedRows) {
    Preconditions.checkArgument(
        removedRows >= 0 && removedRows <= stats.rowCount(),
        "Cannot remove %s of %s rows",
        removedRows,
        stats.rowCount());
    if (removedRows == 0) {
      return stats;
    }

    long remaining = stats.rowCount() - removedRows;
    double kept = (double) remaining / stats.rowCount();
    Map<Integer, CadenceColumnStats> columns = Maps.newHashMap();
    stats
        .columns()
        .forEach(
            (fieldId, column) -> {
              if (column.hasCounts()) {
                long nullCount = Math.min(remaining, Math.round(column.nullCount() * kept));
                columns.put(
                    fieldId,
                    new CadenceColumnStats(
                        fieldId,
                        true,
                        nullCount,
                        remaining - nullCount,
                        Math.round(column.sumLen() * kept),
                        column.maxLen(),
                        column.lower(),
                        column.upper(),
                        column.sketch()));
              } else {
                columns.put(fieldId, column);
              }
            });
    return new CadenceTableStats(remaining, columns, stats.groups());
  }

  /**
   * Unions the sketches of the column groups every input has, for the same field ids in the same
   * order. A group one input lacks is dropped: its sketch would not cover that input's rows, and a
   * distinct count of only some rows must never be served.
   */
  private static Map<List<Integer>, byte[]> combineGroups(
      List<CadenceTableStats> inputs, Schema schema, int lgK) {
    Set<List<Integer>> keys = Sets.newHashSet(inputs.get(0).groups().keySet());
    inputs.forEach(input -> keys.retainAll(input.groups().keySet()));

    Map<List<Integer>, byte[]> groups = Maps.newHashMap();
    for (List<Integer> fieldIds : keys) {
      boolean inSchema =
          fieldIds.stream()
              .map(schema::findField)
              .allMatch(field -> field != null && field.type().isPrimitiveType());
      if (inSchema) {
        List<byte[]> parts =
            inputs.stream().map(input -> input.groups().get(fieldIds)).collect(Collectors.toList());
        groups.put(fieldIds, union(parts, lgK));
      }
    }

    return groups;
  }

  private static CadenceColumnStats combineColumn(
      int fieldId, Type type, List<CadenceColumnStats> parts, int lgK) {
    byte[] sketch = null;
    if (parts.stream().allMatch(part -> part.sketch() != null)) {
      sketch =
          union(parts.stream().map(CadenceColumnStats::sketch).collect(Collectors.toList()), lgK);
    }

    if (!parts.stream().allMatch(CadenceColumnStats::hasCounts)) {
      return sketch == null ? null : CadenceColumnStats.sketchOnly(fieldId, sketch);
    }

    // A part with values but no bound does not track bounds for this type: the result has none.
    boolean boundsKnown =
        parts.stream().allMatch(part -> part.nonNullCount() == 0 || part.lower() != null);
    return new CadenceColumnStats(
        fieldId,
        true,
        parts.stream().mapToLong(CadenceColumnStats::nullCount).sum(),
        parts.stream().mapToLong(CadenceColumnStats::nonNullCount).sum(),
        parts.stream().mapToLong(CadenceColumnStats::sumLen).sum(),
        parts.stream().mapToLong(CadenceColumnStats::maxLen).max().orElse(0L),
        boundsKnown ? extreme(type, parts, true) : null,
        boundsKnown ? extreme(type, parts, false) : null,
        sketch);
  }

  private static byte[] extreme(Type type, List<CadenceColumnStats> parts, boolean lower) {
    Comparator<Object> comparator = Comparators.forType(type.asPrimitiveType());
    byte[] result = null;
    Object resultValue = null;
    for (CadenceColumnStats part : parts) {
      byte[] bound = lower ? part.lower() : part.upper();
      if (bound != null) {
        Object value = Conversions.fromByteBuffer(type, ByteBuffer.wrap(bound));
        int cmp = resultValue == null ? 0 : comparator.compare(value, resultValue);
        if (resultValue == null || (lower ? cmp < 0 : cmp > 0)) {
          result = bound;
          resultValue = value;
        }
      }
    }

    return result;
  }

  static byte[] union(List<byte[]> sketches, int lgK) {
    Union union = SetOperation.builder().setNominalEntries(1 << lgK).buildUnion();
    for (byte[] sketch : sketches) {
      union.union(wrap(sketch));
    }

    return union.getResult().toByteArray();
  }

  static CompactSketch wrap(byte[] sketch) {
    return CompactSketch.wrap(Memory.wrap(sketch));
  }

  static long estimate(byte[] sketch) {
    return Math.round(wrap(sketch).getEstimate());
  }

  /**
   * Keeps one task's sketches under {@code maxBytes}, so the task results of a write with many
   * tasks fit in the driver: lowers the sketches' size (and accuracy) step by step, and drops them
   * if even the smallest size does not fit. Counts and bounds are kept. Column group sketches count
   * towards the budget and are resized and dropped with the column sketches.
   */
  static CadenceTableStats fitSketchBudget(CadenceTableStats stats, long maxBytes, int lgK) {
    if (sketchBytes(stats) <= maxBytes) {
      return stats;
    }

    for (int lg = lgK - 1; lg >= MIN_LG_K; lg -= 1) {
      Map<Integer, CadenceColumnStats> resized = Maps.newHashMap();
      for (CadenceColumnStats column : stats.columns().values()) {
        byte[] sketch = column.sketch();
        resized.put(
            column.fieldId(),
            sketch == null ? column : column.withSketch(union(List.of(sketch), lg)));
      }

      int resizedLgK = lg;
      Map<List<Integer>, byte[]> resizedGroups = Maps.newHashMap();
      stats
          .groups()
          .forEach(
              (fieldIds, sketch) ->
                  resizedGroups.put(fieldIds, union(List.of(sketch), resizedLgK)));

      CadenceTableStats candidate = new CadenceTableStats(stats.rowCount(), resized, resizedGroups);
      if (sketchBytes(candidate) <= maxBytes) {
        return candidate;
      }
    }

    Map<Integer, CadenceColumnStats> withoutSketches = Maps.newHashMap();
    stats.columns().values().forEach(c -> withoutSketches.put(c.fieldId(), c.withoutSketch()));
    return new CadenceTableStats(stats.rowCount(), withoutSketches);
  }

  private static long sketchBytes(CadenceTableStats stats) {
    long columnBytes =
        stats.columns().values().stream()
            .mapToLong(c -> c.sketch() == null ? 0L : c.sketch().length)
            .sum();
    long groupBytes = stats.groups().values().stream().mapToLong(sketch -> sketch.length).sum();
    return columnBytes + groupBytes;
  }
}
