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
import java.nio.ByteOrder;
import java.util.List;
import java.util.Map;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.primitives.Ints;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Collects Cadence statistics over the rows one write task writes: per tracked column, null and
 * non-null counts, lengths, bounds and a theta sketch.
 *
 * <p>Per-type work is resolved once, into one {@link Updater} per column, so the row loop does a
 * null check and one virtual call per column, with no boxing and no allocation.
 *
 * <p>Sketches hash each value's Iceberg single-value serialization ({@link Conversions}), the input
 * of {@code apache-datasketches-theta-v1} Puffin blobs, without materializing it: DataSketches
 * hashes {@code update(long)} and {@code update(int[])} exactly like the little-endian bytes of the
 * value.
 *
 * <p>Per column group, a theta sketch of the value tuples of the rows in which every column of the
 * group is non-null (see {@link GroupUpdater} for the tuple encoding).
 *
 * <p>Statistics never fail the write: the first exception stops collection, and the task reports
 * the failure instead of statistics. Not thread-safe; one instance per write task.
 */
final class CadenceStatsCollector {
  private final CadenceWriteSpec spec;
  private final Updater[] updaters;
  private final GroupUpdater[] groupUpdaters;
  private long rowCount = 0L;
  private RuntimeException failure = null;

  CadenceStatsCollector(CadenceWriteSpec spec) {
    this.spec = spec;
    this.updaters = new Updater[spec.size()];
    for (int i = 0; i < spec.size(); i += 1) {
      updaters[i] = newUpdater(spec.icebergType(i), spec.sparkType(i), spec.lgK());
    }

    this.groupUpdaters = new GroupUpdater[spec.groupCount()];
    for (int i = 0; i < spec.groupCount(); i += 1) {
      groupUpdaters[i] =
          new GroupUpdater(
              spec.groupOrdinals(i),
              spec.groupIcebergTypes(i),
              spec.groupSparkTypes(i),
              spec.lgK());
    }
  }

  void update(InternalRow row) {
    if (failure != null) {
      return;
    }

    try {
      rowCount += 1;
      for (int i = 0; i < updaters.length; i += 1) {
        int ordinal = spec.ordinal(i);
        Updater updater = updaters[i];
        if (row.isNullAt(ordinal)) {
          updater.nullCount += 1;
        } else {
          updater.nonNullCount += 1;
          updater.add(row, ordinal);
        }
      }

      for (GroupUpdater groupUpdater : groupUpdaters) {
        groupUpdater.update(row);
      }
    } catch (RuntimeException e) {
      this.failure = e;
    }
  }

  CadenceTableStats result() {
    if (failure != null) {
      return CadenceTableStats.failed(failure.toString());
    }

    try {
      Map<Integer, CadenceColumnStats> columns = Maps.newHashMap();
      for (int i = 0; i < updaters.length; i += 1) {
        columns.put(spec.fieldId(i), updaters[i].result(spec.fieldId(i), spec.icebergType(i)));
      }

      Map<List<Integer>, byte[]> groups = Maps.newHashMap();
      for (int i = 0; i < groupUpdaters.length; i += 1) {
        groups.put(Ints.asList(spec.groupFieldIds(i)), groupUpdaters[i].result());
      }

      return CadenceStatsMerger.fitSketchBudget(
          new CadenceTableStats(rowCount, columns, groups), spec.maxTaskSketchBytes(), spec.lgK());
    } catch (RuntimeException e) {
      return CadenceTableStats.failed(e.toString());
    }
  }

  private static Updater newUpdater(
      Type icebergType, org.apache.spark.sql.types.DataType sparkType, int lgK) {
    switch (icebergType.typeId()) {
      case BOOLEAN:
        return new BooleanUpdater(lgK);
      case INTEGER:
      case DATE:
        return new IntUpdater(lgK);
      case LONG:
      case TIMESTAMP:
        return new LongUpdater(lgK);
      case FLOAT:
        return new FloatUpdater(lgK);
      case DOUBLE:
        return new DoubleUpdater(lgK);
      case DECIMAL:
        DecimalType decimalType = (DecimalType) sparkType;
        if (decimalType.precision() <= Decimal.MAX_LONG_DIGITS()) {
          return new CompactDecimalUpdater(lgK, decimalType);
        } else {
          return new DecimalUpdater(lgK, decimalType);
        }
      case STRING:
        return new StringUpdater(lgK);
      case BINARY:
      case FIXED:
        return new BinaryUpdater(lgK);
      default:
        throw new IllegalArgumentException(
            "Unsupported type for Cadence statistics: " + icebergType);
    }
  }

  /** Statistics for one column. {@link #add} is called for non-null values only. */
  private abstract static class Updater {
    private long nullCount = 0L;
    private long nonNullCount = 0L;
    private long sumLen = 0L;
    private long maxLen = 0L;
    private final UpdateSketch sketch;

    Updater(int lgK) {
      this.sketch = UpdateSketch.builder().setNominalEntries(1 << lgK).build();
    }

    abstract void add(InternalRow row, int ordinal);

    /** The lower bound as an Iceberg value, or null if none is tracked or no value was seen. */
    Object lower() {
      return null;
    }

    /** The upper bound as an Iceberg value, or null if none is tracked or no value was seen. */
    Object upper() {
      return null;
    }

    UpdateSketch sketch() {
      return sketch;
    }

    void addLength(int length) {
      sumLen += length;
      if (length > maxLen) {
        maxLen = length;
      }
    }

    boolean seenValue() {
      return nonNullCount > 0;
    }

    CadenceColumnStats result(int fieldId, Type type) {
      sketch.rebuild();
      return new CadenceColumnStats(
          fieldId,
          true,
          nullCount,
          nonNullCount,
          sumLen,
          maxLen,
          serialize(type, lower()),
          serialize(type, upper()),
          sketch.compact().toByteArray());
    }

    private static byte[] serialize(Type type, Object value) {
      return value == null ? null : ByteBuffers.toByteArray(Conversions.toByteBuffer(type, value));
    }
  }

  private static class BooleanUpdater extends Updater {
    private static final byte[] FALSE_BYTES = new byte[] {0};
    private static final byte[] TRUE_BYTES = new byte[] {1};
    private boolean seenFalse = false;
    private boolean seenTrue = false;

    BooleanUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      if (row.getBoolean(ordinal)) {
        if (!seenTrue) {
          seenTrue = true;
          sketch().update(TRUE_BYTES);
        }
      } else if (!seenFalse) {
        seenFalse = true;
        sketch().update(FALSE_BYTES);
      }
    }

    @Override
    Object lower() {
      return seenValue() ? !seenFalse : null;
    }

    @Override
    Object upper() {
      return seenValue() ? seenTrue : null;
    }
  }

  /** int and date (days): 4-byte little-endian. */
  private static class IntUpdater extends Updater {
    private final int[] buffer = new int[1];
    private int min = Integer.MAX_VALUE;
    private int max = Integer.MIN_VALUE;

    IntUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      int value = row.getInt(ordinal);
      min = Math.min(min, value);
      max = Math.max(max, value);
      buffer[0] = value;
      sketch().update(buffer);
    }

    @Override
    Object lower() {
      return seenValue() ? min : null;
    }

    @Override
    Object upper() {
      return seenValue() ? max : null;
    }
  }

  /** long and timestamp (microseconds): 8-byte little-endian. */
  private static class LongUpdater extends Updater {
    private long min = Long.MAX_VALUE;
    private long max = Long.MIN_VALUE;

    LongUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      long value = row.getLong(ordinal);
      min = Math.min(min, value);
      max = Math.max(max, value);
      sketch().update(value);
    }

    @Override
    Object lower() {
      return seenValue() ? min : null;
    }

    @Override
    Object upper() {
      return seenValue() ? max : null;
    }
  }

  /** float: the raw IEEE 754 bits, 4-byte little-endian. NaN is hashed but never a bound. */
  private static class FloatUpdater extends Updater {
    private final int[] buffer = new int[1];
    private boolean hasBounds = false;
    private float min = 0f;
    private float max = 0f;

    FloatUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      float value = row.getFloat(ordinal);
      if (!Float.isNaN(value)) {
        if (!hasBounds) {
          hasBounds = true;
          min = value;
          max = value;
        } else {
          min = Float.compare(value, min) < 0 ? value : min;
          max = Float.compare(value, max) > 0 ? value : max;
        }
      }
      buffer[0] = Float.floatToRawIntBits(value);
      sketch().update(buffer);
    }

    @Override
    Object lower() {
      return hasBounds ? min : null;
    }

    @Override
    Object upper() {
      return hasBounds ? max : null;
    }
  }

  /**
   * double: the raw IEEE 754 bits, 8-byte little-endian. Not {@code update(double)}, which
   * canonicalizes values its own way. NaN is hashed but never a bound.
   */
  private static class DoubleUpdater extends Updater {
    private boolean hasBounds = false;
    private double min = 0d;
    private double max = 0d;

    DoubleUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      double value = row.getDouble(ordinal);
      if (!Double.isNaN(value)) {
        if (!hasBounds) {
          hasBounds = true;
          min = value;
          max = value;
        } else {
          min = Double.compare(value, min) < 0 ? value : min;
          max = Double.compare(value, max) > 0 ? value : max;
        }
      }
      sketch().update(Double.doubleToRawLongBits(value));
    }

    @Override
    Object lower() {
      return hasBounds ? min : null;
    }

    @Override
    Object upper() {
      return hasBounds ? max : null;
    }
  }

  /**
   * Decimals whose unscaled value fits in a long: the unscaled value's minimal two's-complement
   * big-endian bytes, as {@code BigInteger.toByteArray()} produces them.
   */
  private static class CompactDecimalUpdater extends Updater {
    private final ByteBuffer buffer = ByteBuffer.allocate(8);
    private final DecimalType type;
    private long min = Long.MAX_VALUE;
    private long max = Long.MIN_VALUE;

    CompactDecimalUpdater(int lgK, DecimalType type) {
      super(lgK);
      this.type = type;
    }

    @Override
    void add(InternalRow row, int ordinal) {
      // An UnsafeRow stores a compact decimal as its unscaled long: read it without a Decimal.
      long unscaled =
          row instanceof UnsafeRow
              ? row.getLong(ordinal)
              : row.getDecimal(ordinal, type.precision(), type.scale()).toUnscaledLong();
      min = Math.min(min, unscaled);
      max = Math.max(max, unscaled);
      buffer.clear();
      for (int i = minimalBytes(unscaled) - 1; i >= 0; i -= 1) {
        buffer.put((byte) (unscaled >> (8 * i)));
      }
      buffer.flip();
      sketch().update(buffer);
    }

    /** The length of {@code BigInteger.valueOf(value).toByteArray()}. */
    static int minimalBytes(long value) {
      int bitLength = 64 - Long.numberOfLeadingZeros(value < 0 ? ~value : value);
      return bitLength / 8 + 1;
    }

    @Override
    Object lower() {
      return seenValue() ? BigDecimal.valueOf(min, type.scale()) : null;
    }

    @Override
    Object upper() {
      return seenValue() ? BigDecimal.valueOf(max, type.scale()) : null;
    }
  }

  private static class DecimalUpdater extends Updater {
    private final DecimalType type;
    private BigDecimal min = null;
    private BigDecimal max = null;

    DecimalUpdater(int lgK, DecimalType type) {
      super(lgK);
      this.type = type;
    }

    @Override
    void add(InternalRow row, int ordinal) {
      BigDecimal value = row.getDecimal(ordinal, type.precision(), type.scale()).toJavaBigDecimal();
      min = min == null || value.compareTo(min) < 0 ? value : min;
      max = max == null || value.compareTo(max) > 0 ? value : max;
      sketch().update(value.unscaledValue().toByteArray());
    }

    @Override
    Object lower() {
      return min;
    }

    @Override
    Object upper() {
      return max;
    }
  }

  /** string: UTF-8 bytes, copied into a reused buffer. No bounds, as with Spark's ANALYZE. */
  private static class StringUpdater extends Updater {
    private ByteBuffer buffer = ByteBuffer.allocate(64);

    StringUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      UTF8String value = row.getUTF8String(ordinal);
      int length = value.numBytes();
      addLength(length);
      if (length > buffer.capacity()) {
        buffer = ByteBuffer.allocate(Integer.highestOneBit(length) << 1);
      }
      buffer.clear();
      value.writeTo(buffer);
      buffer.flip();
      sketch().update(buffer);
    }
  }

  /** binary and fixed: the bytes. No bounds. */
  private static class BinaryUpdater extends Updater {
    BinaryUpdater(int lgK) {
      super(lgK);
    }

    @Override
    void add(InternalRow row, int ordinal) {
      byte[] value = row.getBinary(ordinal);
      addLength(value.length);
      sketch().update(value);
    }
  }

  /**
   * A theta sketch of one column group's value tuples, over the rows in which every column of the
   * group is non-null.
   *
   * <p>A tuple is hashed as the concatenation, in the group's column order, of each value's Iceberg
   * single-value serialization ({@link Conversions}, the bytes the column sketches hash) preceded
   * by its length as a 4-byte big-endian integer. The encoding depends only on the values and their
   * types, never on the table, so the sketches of two tables' groups can be intersected to estimate
   * how many key tuples they share. The length prefixes keep tuples of variable-length values
   * apart: ("ab", "c") and ("a", "bc") hash differently.
   *
   * <p>The tuple is built in a reused buffer; only decimals wider than a long and binaries
   * allocate, as their column updaters do.
   */
  private static final class GroupUpdater {
    private final int[] ordinals;
    private final Type.TypeID[] typeIds;
    private final DecimalType[] decimalTypes;
    private final UpdateSketch sketch;
    private ByteBuffer buffer = ByteBuffer.allocate(64);

    GroupUpdater(
        int[] ordinals,
        Type[] icebergTypes,
        org.apache.spark.sql.types.DataType[] sparkTypes,
        int lgK) {
      this.ordinals = ordinals;
      this.typeIds = new Type.TypeID[ordinals.length];
      this.decimalTypes = new DecimalType[ordinals.length];
      for (int i = 0; i < ordinals.length; i += 1) {
        typeIds[i] = icebergTypes[i].typeId();
        if (typeIds[i] == Type.TypeID.DECIMAL) {
          decimalTypes[i] = (DecimalType) sparkTypes[i];
        }
      }

      this.sketch = UpdateSketch.builder().setNominalEntries(1 << lgK).build();
    }

    void update(InternalRow row) {
      for (int ordinal : ordinals) {
        if (row.isNullAt(ordinal)) {
          return;
        }
      }

      buffer.clear();
      // the length prefixes are big-endian whatever a previous use left the buffer's order as
      buffer.order(ByteOrder.BIG_ENDIAN);
      for (int i = 0; i < ordinals.length; i += 1) {
        append(row, i);
      }

      buffer.flip();
      sketch.update(buffer);
    }

    private void append(InternalRow row, int column) {
      int ordinal = ordinals[column];
      switch (typeIds[column]) {
        case BOOLEAN:
          reserve(1).put((byte) (row.getBoolean(ordinal) ? 1 : 0));
          break;
        case INTEGER:
        case DATE:
          // fixed-width values are little-endian in the single-value serialization
          reserve(4).putInt(Integer.reverseBytes(row.getInt(ordinal)));
          break;
        case LONG:
        case TIMESTAMP:
          reserve(8).putLong(Long.reverseBytes(row.getLong(ordinal)));
          break;
        case FLOAT:
          int floatBits = Float.floatToRawIntBits(row.getFloat(ordinal));
          reserve(4).putInt(Integer.reverseBytes(floatBits));
          break;
        case DOUBLE:
          long doubleBits = Double.doubleToRawLongBits(row.getDouble(ordinal));
          reserve(8).putLong(Long.reverseBytes(doubleBits));
          break;
        case DECIMAL:
          appendDecimal(row, ordinal, decimalTypes[column]);
          break;
        case STRING:
          UTF8String string = row.getUTF8String(ordinal);
          string.writeTo(reserve(string.numBytes()));
          break;
        case BINARY:
        case FIXED:
          byte[] binary = row.getBinary(ordinal);
          reserve(binary.length).put(binary);
          break;
        default:
          throw new IllegalArgumentException(
              "Unsupported type for Cadence statistics: " + typeIds[column]);
      }
    }

    /** The unscaled value's minimal two's-complement big-endian bytes. */
    private void appendDecimal(InternalRow row, int ordinal, DecimalType type) {
      if (type.precision() <= Decimal.MAX_LONG_DIGITS()) {
        long unscaled =
            row instanceof UnsafeRow
                ? row.getLong(ordinal)
                : row.getDecimal(ordinal, type.precision(), type.scale()).toUnscaledLong();
        int length = CompactDecimalUpdater.minimalBytes(unscaled);
        ByteBuffer target = reserve(length);
        for (int i = length - 1; i >= 0; i -= 1) {
          target.put((byte) (unscaled >> (8 * i)));
        }
      } else {
        byte[] unscaled =
            row.getDecimal(ordinal, type.precision(), type.scale())
                .toJavaBigDecimal()
                .unscaledValue()
                .toByteArray();
        reserve(unscaled.length).put(unscaled);
      }
    }

    /** Writes a value's length prefix and returns the buffer with room for the value. */
    private ByteBuffer reserve(int length) {
      int needed = 4 + length;
      if (buffer.remaining() < needed) {
        int capacity = Integer.highestOneBit(buffer.position() + needed) << 1;
        ByteBuffer larger = ByteBuffer.allocate(capacity);
        buffer.flip();
        larger.put(buffer);
        this.buffer = larger;
      }

      buffer.putInt(length);
      return buffer;
    }

    byte[] result() {
      sketch.rebuild();
      return sketch.compact().toByteArray();
    }
  }
}
