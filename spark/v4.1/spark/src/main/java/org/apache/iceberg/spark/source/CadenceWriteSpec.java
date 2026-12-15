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

import java.io.Serializable;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.BooleanType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DateType;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.DoubleType;
import org.apache.spark.sql.types.FloatType;
import org.apache.spark.sql.types.IntegerType;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampNTZType;
import org.apache.spark.sql.types.TimestampType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What a write collects Cadence statistics on: the tracked columns' ordinals in the rows the writer
 * receives, their Iceberg field ids and types, and the sketch settings; and the same for the
 * columns of each column group to keep a sketch of value tuples for. Built on the driver and
 * shipped to executors with the writer factory.
 */
final class CadenceWriteSpec implements Serializable {
  private static final Logger LOG = LoggerFactory.getLogger(CadenceWriteSpec.class);

  // Every group costs a sketch per write task and a blob per snapshot.
  static final int MAX_COLUMN_GROUPS = 16;

  private final int[] ordinals;
  private final int[] fieldIds;
  private final Type[] icebergTypes;
  private final DataType[] sparkTypes;
  private final int[][] groupOrdinals;
  private final int[][] groupFieldIds;
  private final Type[][] groupIcebergTypes;
  private final DataType[][] groupSparkTypes;
  private final int lgK;
  private final long maxTaskSketchBytes;

  private CadenceWriteSpec(
      int[] ordinals,
      int[] fieldIds,
      Type[] icebergTypes,
      DataType[] sparkTypes,
      int[][] groupOrdinals,
      int[][] groupFieldIds,
      Type[][] groupIcebergTypes,
      DataType[][] groupSparkTypes,
      int lgK,
      long maxTaskSketchBytes) {
    this.ordinals = ordinals;
    this.fieldIds = fieldIds;
    this.icebergTypes = icebergTypes;
    this.sparkTypes = sparkTypes;
    this.groupOrdinals = groupOrdinals;
    this.groupFieldIds = groupFieldIds;
    this.groupIcebergTypes = groupIcebergTypes;
    this.groupSparkTypes = groupSparkTypes;
    this.lgK = lgK;
    this.maxTaskSketchBytes = maxTaskSketchBytes;
  }

  /**
   * Selects the columns to track: top-level columns of a supported type, restricted to {@code
   * selected} (lower-case names) when it is not empty, in schema order, at most {@code maxColumns}.
   * Columns of the write schema line up by position with the Spark rows.
   *
   * <p>{@code columnGroups} (lower-case names) are tracked independently of the selected columns: a
   * group is kept if it has at least two columns and all of them are top-level columns of a
   * supported type in this table, and is skipped otherwise, as the setting is shared by all tables.
   * At most {@link #MAX_COLUMN_GROUPS} groups are kept.
   */
  static CadenceWriteSpec of(
      Schema writeSchema,
      StructType sparkSchema,
      Set<String> selected,
      List<List<String>> columnGroups,
      int maxColumns,
      int lgK,
      long maxTaskSketchBytes) {
    List<Integer> ordinals = Lists.newArrayList();
    List<Types.NestedField> fields = Lists.newArrayList();
    List<Types.NestedField> columns = writeSchema.columns();
    int count = Math.min(columns.size(), sparkSchema.fields().length);
    for (int ordinal = 0; ordinal < count && fields.size() < maxColumns; ordinal += 1) {
      Types.NestedField field = columns.get(ordinal);
      DataType sparkType = sparkSchema.fields()[ordinal].dataType();
      boolean isSelected =
          selected.isEmpty() || selected.contains(field.name().toLowerCase(Locale.ROOT));
      if (isSelected
          && !MetadataColumns.isMetadataColumn(field.fieldId())
          && isSupported(field.type(), sparkType)) {
        ordinals.add(ordinal);
        fields.add(field);
      }
    }

    List<int[]> groups = groupOrdinals(writeSchema, sparkSchema, columnGroups);
    return new CadenceWriteSpec(
        ordinals.stream().mapToInt(Integer::intValue).toArray(),
        fields.stream().mapToInt(Types.NestedField::fieldId).toArray(),
        fields.stream().map(Types.NestedField::type).toArray(Type[]::new),
        ordinals.stream().map(o -> sparkSchema.fields()[o].dataType()).toArray(DataType[]::new),
        groups.toArray(new int[0][]),
        groups.stream()
            .map(group -> IntStream.of(group).map(o -> columns.get(o).fieldId()).toArray())
            .toArray(int[][]::new),
        groups.stream()
            .map(group -> IntStream.of(group).mapToObj(o -> columns.get(o).type()))
            .map(types -> types.toArray(Type[]::new))
            .toArray(Type[][]::new),
        groups.stream()
            .map(group -> IntStream.of(group).mapToObj(o -> sparkSchema.fields()[o].dataType()))
            .map(types -> types.toArray(DataType[]::new))
            .toArray(DataType[][]::new),
        lgK,
        maxTaskSketchBytes);
  }

  /** The row ordinals of each column group that applies to this table, in the group's order. */
  private static List<int[]> groupOrdinals(
      Schema writeSchema, StructType sparkSchema, List<List<String>> columnGroups) {
    List<Types.NestedField> columns = writeSchema.columns();
    int count = Math.min(columns.size(), sparkSchema.fields().length);
    Map<String, Integer> supported = Maps.newHashMap();
    for (int ordinal = 0; ordinal < count; ordinal += 1) {
      Types.NestedField field = columns.get(ordinal);
      if (!MetadataColumns.isMetadataColumn(field.fieldId())
          && isSupported(field.type(), sparkSchema.fields()[ordinal].dataType())) {
        supported.putIfAbsent(field.name().toLowerCase(Locale.ROOT), ordinal);
      }
    }

    List<int[]> groups = Lists.newArrayList();
    Set<List<String>> seen = Sets.newHashSet();
    for (List<String> group : columnGroups) {
      if (group.size() < 2) {
        LOG.warn("Cadence: ignoring column group {}: a group needs at least 2 columns", group);
      } else if (supported.keySet().containsAll(group) && seen.add(group)) {
        if (groups.size() == MAX_COLUMN_GROUPS) {
          LOG.warn(
              "Cadence: more than {} column groups apply to the written table; ignoring {} and"
                  + " any after it",
              MAX_COLUMN_GROUPS,
              group);
          break;
        }

        groups.add(group.stream().mapToInt(supported::get).toArray());
      }
    }

    return groups;
  }

  /**
   * Whether a column is tracked: the Iceberg type has a single-value serialization the collector
   * reproduces, and the Spark type is the one Iceberg maps it to. Strings are hashed as UTF-8
   * bytes, which counts distinct values only under a collation where equal means byte-equal.
   */
  static boolean isSupported(Type icebergType, DataType sparkType) {
    switch (icebergType.typeId()) {
      case BOOLEAN:
        return sparkType instanceof BooleanType;
      case INTEGER:
        return sparkType instanceof IntegerType;
      case DATE:
        return sparkType instanceof DateType;
      case LONG:
        return sparkType instanceof LongType;
      case TIMESTAMP:
        return sparkType instanceof TimestampType || sparkType instanceof TimestampNTZType;
      case FLOAT:
        return sparkType instanceof FloatType;
      case DOUBLE:
        return sparkType instanceof DoubleType;
      case DECIMAL:
        return sparkType instanceof DecimalType;
      case STRING:
        return sparkType instanceof StringType && ((StringType) sparkType).supportsBinaryEquality();
      case BINARY:
      case FIXED:
        return sparkType instanceof BinaryType;
      default:
        return false;
    }
  }

  int size() {
    return ordinals.length;
  }

  int ordinal(int column) {
    return ordinals[column];
  }

  int fieldId(int column) {
    return fieldIds[column];
  }

  Type icebergType(int column) {
    return icebergTypes[column];
  }

  DataType sparkType(int column) {
    return sparkTypes[column];
  }

  int groupCount() {
    return groupOrdinals.length;
  }

  /** The row ordinals of a group's columns, in the group's order. */
  int[] groupOrdinals(int group) {
    return groupOrdinals[group];
  }

  /** The field ids of a group's columns, in the group's order: the group's identity. */
  int[] groupFieldIds(int group) {
    return groupFieldIds[group];
  }

  Type[] groupIcebergTypes(int group) {
    return groupIcebergTypes[group];
  }

  DataType[] groupSparkTypes(int group) {
    return groupSparkTypes[group];
  }

  int lgK() {
    return lgK;
  }

  long maxTaskSketchBytes() {
    return maxTaskSketchBytes;
  }

  /**
   * This spec with each task's sketch budget raised to its share of a budget for the whole write,
   * if that is larger: a write with few tasks can keep full-size sketches, while the sketch bytes
   * all tasks send to the driver stay bounded.
   */
  CadenceWriteSpec withJobSketchBudget(long maxJobSketchBytes, int numTasks) {
    long share = maxJobSketchBytes / Math.max(numTasks, 1);
    if (share <= maxTaskSketchBytes) {
      return this;
    }

    return new CadenceWriteSpec(
        ordinals,
        fieldIds,
        icebergTypes,
        sparkTypes,
        groupOrdinals,
        groupFieldIds,
        groupIcebergTypes,
        groupSparkTypes,
        lgK,
        share);
  }
}
