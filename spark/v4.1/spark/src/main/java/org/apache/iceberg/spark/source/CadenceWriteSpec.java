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
import java.util.Set;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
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

/**
 * What a write collects Cadence statistics on: the tracked columns' ordinals in the rows the writer
 * receives, their Iceberg field ids and types, and the sketch settings. Built on the driver and
 * shipped to executors with the writer factory.
 */
final class CadenceWriteSpec implements Serializable {
  private final int[] ordinals;
  private final int[] fieldIds;
  private final Type[] icebergTypes;
  private final DataType[] sparkTypes;
  private final int lgK;
  private final long maxTaskSketchBytes;

  private CadenceWriteSpec(
      int[] ordinals,
      int[] fieldIds,
      Type[] icebergTypes,
      DataType[] sparkTypes,
      int lgK,
      long maxTaskSketchBytes) {
    this.ordinals = ordinals;
    this.fieldIds = fieldIds;
    this.icebergTypes = icebergTypes;
    this.sparkTypes = sparkTypes;
    this.lgK = lgK;
    this.maxTaskSketchBytes = maxTaskSketchBytes;
  }

  /**
   * Selects the columns to track: top-level columns of a supported type, restricted to {@code
   * selected} (lower-case names) when it is not empty, in schema order, at most {@code maxColumns}.
   * Columns of the write schema line up by position with the Spark rows.
   */
  static CadenceWriteSpec of(
      Schema writeSchema,
      StructType sparkSchema,
      Set<String> selected,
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

    return new CadenceWriteSpec(
        ordinals.stream().mapToInt(Integer::intValue).toArray(),
        fields.stream().mapToInt(Types.NestedField::fieldId).toArray(),
        fields.stream().map(Types.NestedField::type).toArray(Type[]::new),
        ordinals.stream().map(o -> sparkSchema.fields()[o].dataType()).toArray(DataType[]::new),
        lgK,
        maxTaskSketchBytes);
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

    return new CadenceWriteSpec(ordinals, fieldIds, icebergTypes, sparkTypes, lgK, share);
  }
}
