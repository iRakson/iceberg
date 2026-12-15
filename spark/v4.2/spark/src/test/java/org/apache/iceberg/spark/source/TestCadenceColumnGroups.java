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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.datasketches.theta.Intersection;
import org.apache.datasketches.theta.SetOperation;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;

public class TestCadenceColumnGroups extends TestBaseWithCatalog {

  // a = id mod 40, null when id mod 11 = 0; b = 'k' + (id mod 7), null when id mod 13 = 0;
  // c = id mod 9; d = 2024-01-01 + (id mod 5); big = id mod 3; bin = the digits of id mod 4.
  private static final String COLUMNS =
      "id BIGINT, a INT, b STRING, c DECIMAL(10, 2), d DATE, big DECIMAL(30, 5), bin BINARY, "
          + "st STRUCT<x: INT>";

  private static final Map<String, String> CBO =
      ImmutableMap.of(SQLConf.CBO_ENABLED().key(), "true");

  private String otherTableName;

  @BeforeEach
  public void enableCadence() {
    sql("USE %s", catalogName);
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "true");
    this.otherTableName = tableName + "_other";
  }

  @AfterEach
  public void dropTablesAndResetConf() {
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_ENABLED);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_COLUMNS);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_COLUMN_GROUPS);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_MAX_COLUMNS);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_MAX_TASK_SKETCH_BYTES);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_MAX_JOB_SKETCH_BYTES);
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS %s", otherTableName);
  }

  private static String rows(long from, long to) {
    return String.format(
        "SELECT id, "
            + "IF(pmod(id, 11) = 0, NULL, CAST(pmod(id, 40) AS INT)) AS a, "
            + "IF(pmod(id, 13) = 0, NULL, concat('k', CAST(pmod(id, 7) AS STRING))) AS b, "
            + "CAST(pmod(id, 9) AS DECIMAL(10, 2)) AS c, "
            + "date_add(DATE '2024-01-01', CAST(pmod(id, 5) AS INT)) AS d, "
            + "CAST(pmod(id, 3) AS DECIMAL(30, 5)) AS big, "
            + "CAST(CAST(pmod(id, 4) AS STRING) AS BINARY) AS bin, "
            + "named_struct('x', CAST(id AS INT)) AS st "
            + "FROM range(%d, %d, 1, 4)",
        from, to);
  }

  private void setGroups(String groups) {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_COLUMN_GROUPS, groups);
  }

  private void createTable() {
    sql("CREATE TABLE %s (%s) USING iceberg", tableName, COLUMNS);
  }

  private void append(long from, long to) {
    sql("INSERT INTO %s %s", tableName, rows(from, to));
  }

  private Table table(String name) {
    try {
      return Spark3Util.loadIcebergTable(spark, name);
    } catch (NoSuchTableException | ParseException e) {
      throw new IllegalStateException(e);
    }
  }

  private Table table() {
    return table(tableName);
  }

  private CadenceTableStats currentStats(Table table) {
    Optional<CadenceTableStats> stats =
        CadenceStatsFiles.loadForMerge(table, table.currentSnapshot());
    assertThat(stats).as("statistics of the current snapshot").isPresent();
    return stats.get();
  }

  private static List<Integer> ids(Table table, String... names) {
    return Arrays.stream(names)
        .map(name -> table.schema().findField(name).fieldId())
        .collect(Collectors.toList());
  }

  private static long estimate(byte[] sketch) {
    return CadenceStatsMerger.estimate(sketch);
  }

  private static double intersection(byte[] first, byte[] second) {
    Intersection intersection = SetOperation.builder().buildIntersection();
    intersection.intersect(CadenceStatsMerger.wrap(first));
    intersection.intersect(CadenceStatsMerger.wrap(second));
    return intersection.getResult().getEstimate();
  }

  private long countDistinct(String name, String columns) {
    return (long) scalarSql("SELECT count(DISTINCT %s) FROM %s", columns, name);
  }

  /**
   * A sketch of the distinct tuples of a table's columns built the documented way, independently of
   * the writer: each value's Iceberg single-value serialization, preceded by its length as 4
   * big-endian bytes. {@code select} lists the columns as Iceberg values (a date as its day
   * number).
   */
  private byte[] referenceSketch(Table table, List<String> columns, String select) {
    String notNull =
        columns.stream().map(name -> name + " IS NOT NULL").collect(Collectors.joining(" AND "));
    UpdateSketch sketch = UpdateSketch.builder().setNominalEntries(1 << 12).build();
    for (Object[] row : sql("SELECT DISTINCT %s FROM %s WHERE %s", select, tableName, notNull)) {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (DataOutputStream out = new DataOutputStream(bytes)) {
        for (int i = 0; i < columns.size(); i += 1) {
          Object value = row[i] instanceof byte[] ? ByteBuffer.wrap((byte[]) row[i]) : row[i];
          byte[] serialized =
              ByteBuffers.toByteArray(
                  Conversions.toByteBuffer(table.schema().findType(columns.get(i)), value));
          out.writeInt(serialized.length);
          out.write(serialized);
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }

      sketch.update(bytes.toByteArray());
    }

    return sketch.compact().toByteArray();
  }

  private Statistics scanStatistics(String name) {
    SparkScanBuilder builder =
        new SparkScanBuilder(spark, table(name), CaseInsensitiveStringMap.empty());
    return ((SparkScan) builder.build()).estimateStatistics();
  }

  // Spark has no interface for these: it calls them by reflection, as public members of a public
  // class.
  @SuppressWarnings("unchecked")
  private static Map<List<String>, Long> groupDistinctCounts(Statistics stats) throws Exception {
    assertThat(Modifier.isPublic(stats.getClass().getModifiers())).isTrue();
    Method method = stats.getClass().getMethod("columnGroupDistinctCounts");
    assertThat(method.getGenericReturnType().getTypeName())
        .isEqualTo("java.util.Map<java.util.List<java.lang.String>, java.lang.Long>");
    return (Map<List<String>, Long>) method.invoke(stats);
  }

  private static byte[] keySketch(Statistics stats, List<String> columns) throws Exception {
    Method method = stats.getClass().getMethod("keySketch", List.class);
    assertThat(method.getReturnType()).isEqualTo(byte[].class);
    return (byte[]) method.invoke(stats, columns);
  }

  @TestTemplate
  public void testGroupSketchesCountDistinctTuples() throws Exception {
    // unknown columns, nested columns and unsupported types skip a group; one column is no group
    setGroups("a+b, ID + A ,c+d+big+bin,a+nope,st+a,a.x+b,a,,b+");
    createTable();
    append(0, 3000);

    Table table = table();
    CadenceTableStats stats = currentStats(table);
    assertThat(stats.groups().keySet())
        .containsExactlyInAnyOrder(
            ids(table, "a", "b"), ids(table, "id", "a"), ids(table, "c", "d", "big", "bin"));

    // rows with a null in any column of the group are not counted, as count(DISTINCT a, b)
    assertThat(sql("SELECT * FROM %s WHERE a IS NULL OR b IS NULL", tableName)).isNotEmpty();
    assertThat(estimate(stats.groups().get(ids(table, "a", "b"))))
        .isEqualTo(countDistinct(tableName, "a, b"))
        .isEqualTo(280L);
    assertThat(estimate(stats.groups().get(ids(table, "id", "a"))))
        .isEqualTo(countDistinct(tableName, "id, a"));
    assertThat(estimate(stats.groups().get(ids(table, "c", "d", "big", "bin"))))
        .isEqualTo(countDistinct(tableName, "c, d, big, bin"))
        .isEqualTo(180L);

    // the tuples are hashed exactly as documented: every reference tuple is in the sketch
    byte[] strings = referenceSketch(table, ImmutableList.of("a", "b"), "a, b");
    assertThat(intersection(strings, stats.groups().get(ids(table, "a", "b")))).isEqualTo(280.0);
    byte[] mixed =
        referenceSketch(
            table,
            ImmutableList.of("c", "d", "big", "bin"),
            "c, datediff(d, DATE '1970-01-01'), big, bin");
    assertThat(intersection(mixed, stats.groups().get(ids(table, "c", "d", "big", "bin"))))
        .isEqualTo(180.0);
    byte[] longs = referenceSketch(table, ImmutableList.of("id", "a"), "id, a");
    assertThat(intersection(longs, stats.groups().get(ids(table, "id", "a"))))
        .isEqualTo(estimate(longs));

    // a group is its own blob type: no reader of standard theta blobs takes it for a column's NDV
    StatisticsFile file = CadenceStatsFiles.fileFor(table, table.currentSnapshot()).orElseThrow();
    assertThat(file.blobMetadata())
        .filteredOn(blob -> blob.type().equals(StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1))
        .hasSize(7)
        .allSatisfy(blob -> assertThat(blob.fields()).hasSize(1));
    List<BlobMetadata> groupBlobs =
        file.blobMetadata().stream()
            .filter(blob -> blob.type().equals(CadenceStatsFiles.GROUP_BLOB_TYPE))
            .collect(Collectors.toList());
    assertThat(groupBlobs).hasSize(3);
    assertThat(groupBlobs)
        .filteredOn(blob -> blob.fields().equals(ids(table, "a", "b")))
        .singleElement()
        .satisfies(blob -> assertThat(blob.properties()).containsEntry("ndv", "280"));
  }

  @TestTemplate
  public void testLargeGroupIsEstimatedWithinSketchError() throws Exception {
    setGroups("id+a");
    createTable();
    append(0, 100_000);

    Table table = table();
    long exact = countDistinct(tableName, "id, a");
    assertThat(exact).isGreaterThan(90_000L).isLessThan(100_000L);
    assertThat((double) estimate(currentStats(table).groups().get(ids(table, "id", "a"))))
        .isBetween(exact * 0.95, exact * 1.05);
  }

  @TestTemplate
  public void testAppendMergesGroupSketches() throws Exception {
    setGroups("a+b,id+a");
    createTable();
    append(0, 100);
    append(100, 20_000);
    append(20_000, 40_000);

    Table table = table();
    CadenceTableStats incremental = currentStats(table);
    assertThat(estimate(incremental.groups().get(ids(table, "a", "b"))))
        .isEqualTo(countDistinct(tableName, "a, b"))
        .isEqualTo(280L);
    long exact = countDistinct(tableName, "id, a");
    long incrementalEstimate = estimate(incremental.groups().get(ids(table, "id", "a")));
    assertThat((double) incrementalEstimate).isBetween(exact * 0.95, exact * 1.05);

    // the same rows written at once
    sql("INSERT OVERWRITE %s %s", tableName, rows(0, 40_000));
    table = table();
    CadenceTableStats oneShot = currentStats(table);
    assertThat(estimate(oneShot.groups().get(ids(table, "a", "b")))).isEqualTo(280L);
    long oneShotEstimate = estimate(oneShot.groups().get(ids(table, "id", "a")));
    assertThat((double) oneShotEstimate).isBetween(exact * 0.95, exact * 1.05);
    assertThat((double) incrementalEstimate)
        .isBetween(oneShotEstimate * 0.97, oneShotEstimate * 1.03);
    assertThat(
            intersection(
                incremental.groups().get(ids(table, "id", "a")),
                oneShot.groups().get(ids(table, "id", "a"))))
        .as("both sketches hold the same tuples")
        .isBetween(exact * 0.95, exact * 1.05);
  }

  @TestTemplate
  public void testAppendOntoParentWithoutGroupDropsGroup() throws Exception {
    createTable();
    append(0, 1000);
    Table table = table();
    assertThat(currentStats(table).groups()).isEmpty();

    // the parent's rows were never observed as tuples: the group would cover only the new rows
    setGroups("a+b,id+a");
    append(1000, 2000);
    table = table();
    CadenceTableStats stats = currentStats(table);
    assertThat(stats.rowCount()).isEqualTo(2000L);
    assertThat(stats.groups()).isEmpty();
    assertThat(stats.columns()).isNotEmpty();
    StatisticsFile file = CadenceStatsFiles.fileFor(table, table.currentSnapshot()).orElseThrow();
    assertThat(file.blobMetadata())
        .noneMatch(blob -> blob.type().equals(CadenceStatsFiles.GROUP_BLOB_TYPE));
    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics scan = scanStatistics(tableName);
            assertThat(groupDistinctCounts(scan)).isEmpty();
            assertThat(keySketch(scan, ImmutableList.of("a", "b"))).isNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });

    // the same columns in another order are another group
    sql("INSERT OVERWRITE %s %s", tableName, rows(0, 500));
    setGroups("b+a");
    append(500, 1000);
    table = table();
    assertThat(currentStats(table).groups()).isEmpty();
  }

  @TestTemplate
  public void testOverwriteReplacesGroupSketches() throws Exception {
    setGroups("id+a");
    createTable();
    append(0, 1000);
    sql("INSERT OVERWRITE %s %s", tableName, rows(5000, 5100));

    Table table = table();
    CadenceTableStats stats = currentStats(table);
    assertThat(stats.rowCount()).isEqualTo(100L);
    byte[] sketch = stats.groups().get(ids(table, "id", "a"));
    assertThat(estimate(sketch)).isEqualTo(countDistinct(tableName, "id, a")).isEqualTo(91L);
    assertThat(intersection(sketch, referenceSketch(table, ImmutableList.of("id", "a"), "id, a")))
        .isEqualTo(91.0);

    // an overwrite observes every row, so it can start a group the table did not have
    setGroups("a+b");
    sql("INSERT OVERWRITE %s %s", tableName, rows(0, 1000));
    table = table();
    assertThat(currentStats(table).groups().keySet()).containsExactly(ids(table, "a", "b"));
  }

  @TestTemplate
  public void testGroupsDoNotNeedTrackedColumns() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_COLUMNS, "id");
    setGroups("a+b");
    createTable();
    append(0, 1000);

    Table table = table();
    CadenceTableStats stats = currentStats(table);
    assertThat(stats.columns().keySet()).containsExactly(table.schema().findField("id").fieldId());
    assertThat(estimate(stats.groups().get(ids(table, "a", "b")))).isEqualTo(280L);

    // not even one tracked column
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_COLUMNS, "0");
    sql("INSERT OVERWRITE %s %s", tableName, rows(0, 1000));
    table = table();
    stats = currentStats(table);
    assertThat(stats.columns()).isEmpty();
    assertThat(estimate(stats.groups().get(ids(table, "a", "b")))).isEqualTo(280L);
    append(1000, 2000);
    table = table();
    assertThat(estimate(currentStats(table).groups().get(ids(table, "a", "b")))).isEqualTo(280L);
  }

  @TestTemplate
  public void testGroupLimit() throws Exception {
    // 21 groups apply; the first 16 are kept
    String groups =
        ImmutableList.of("id", "a", "b", "c", "d", "big", "bin").stream()
            .flatMap(
                first ->
                    ImmutableList.of("id", "a", "b", "c", "d", "big", "bin").stream()
                        .filter(second -> first.compareTo(second) < 0)
                        .map(second -> first + "+" + second))
            .collect(Collectors.joining(","));
    setGroups(groups);
    createTable();
    append(0, 100);

    Table table = table();
    assertThat(currentStats(table).groups()).hasSize(CadenceWriteSpec.MAX_COLUMN_GROUPS);
  }

  @TestTemplate
  public void testGroupSketchesCountTowardsTheSketchBudget() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_COLUMNS, "a");
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_TASK_SKETCH_BYTES, "16k");
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_JOB_SKETCH_BYTES, "16k");
    setGroups("id+a");
    createTable();
    sql("INSERT INTO %s %s", tableName, rows(0, 100_000).replace(", 4)", ", 1)"));

    Table table = table();
    byte[] sketch = currentStats(table).groups().get(ids(table, "id", "a"));
    assertThat(sketch.length).isLessThan(16 * 1024);
    long exact = countDistinct(tableName, "id, a");
    assertThat((double) estimate(sketch)).isBetween(exact * 0.85, exact * 1.15);
  }

  @TestTemplate
  public void testScanServesGroupCountsAndKeySketches() throws Exception {
    setGroups("a+b,id+a");
    createTable();
    append(0, 3000);

    Table table = table();
    CadenceTableStats written = currentStats(table);
    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats))
                .containsOnlyKeys(ImmutableList.of("a", "b"), ImmutableList.of("id", "a"))
                .containsEntry(ImmutableList.of("a", "b"), 280L)
                .containsEntry(ImmutableList.of("id", "a"), countDistinct(tableName, "id, a"));

            // a group: exactly its columns in its order, in any case
            byte[] group = keySketch(stats, ImmutableList.of("A", "b"));
            assertThat(group).isEqualTo(written.groups().get(ids(table, "a", "b")));
            assertThat(estimate(group)).isEqualTo(280L);
            assertThat(keySketch(stats, ImmutableList.of("a", "b"))).isEqualTo(group);
            assertThat(keySketch(stats, ImmutableList.of("b", "a"))).isNull();
            assertThat(keySketch(stats, ImmutableList.of("a", "b", "id"))).isNull();
            assertThat(keySketch(stats, ImmutableList.of("a", "c"))).isNull();

            // one column: its NDV sketch
            for (String column : ImmutableList.of("id", "a", "b", "c")) {
              byte[] sketch = keySketch(stats, ImmutableList.of(column));
              assertThat(estimate(sketch))
                  .as("key sketch of %s", column)
                  .isEqualTo(
                      stats
                          .columnStats()
                          .get(FieldReference.column(column))
                          .distinctCount()
                          .getAsLong());
            }

            assertThat(keySketch(stats, ImmutableList.of("ID"))).isNotNull();
            assertThat(keySketch(stats, ImmutableList.of("nope"))).isNull();
            assertThat(keySketch(stats, ImmutableList.of("st.x"))).isNull();
            assertThat(keySketch(stats, ImmutableList.of("a", "nope"))).isNull();
            assertThat(keySketch(stats, ImmutableList.of())).isNull();
            assertThat(keySketch(stats, null)).isNull();
            assertThat(keySketch(stats, Arrays.asList("a", null))).isNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });

    // with plan statistics instead of the CBO
    withSQLConf(
        ImmutableMap.of(SQLConf.PLAN_STATS_ENABLED().key(), "true"),
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats)).hasSize(2);
            assertThat(keySketch(stats, ImmutableList.of("a", "b"))).isNotNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });

    // without either, or with column statistics off, nothing is served
    Statistics unreported = scanStatistics(tableName);
    assertThat(groupDistinctCounts(unreported)).isEmpty();
    assertThat(keySketch(unreported, ImmutableList.of("a", "b"))).isNull();
    assertThat(keySketch(unreported, ImmutableList.of("id"))).isNull();
    withSQLConf(
        ImmutableMap.of(
            SQLConf.CBO_ENABLED().key(), "true", SparkSQLProperties.REPORT_COLUMN_STATS, "false"),
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats)).isEmpty();
            assertThat(keySketch(stats, ImmutableList.of("a", "b"))).isNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  @TestTemplate
  public void testScanServesGroupsOfAnAncestor() throws Exception {
    setGroups("a+b");
    createTable();
    append(0, 1000);
    Snapshot withStats = table().currentSnapshot();
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    append(1000, 2000);

    Table table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
    byte[] ancestor =
        CadenceStatsFiles.loadForMerge(table, withStats)
            .orElseThrow()
            .groups()
            .get(ids(table, "a", "b"));
    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats)).containsEntry(ImmutableList.of("a", "b"), 280L);
            assertThat(keySketch(stats, ImmutableList.of("a", "b"))).isEqualTo(ancestor);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });

    // a dropped column takes its groups with it
    sql("ALTER TABLE %s DROP COLUMN b", tableName);
    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats)).isEmpty();
            assertThat(keySketch(stats, ImmutableList.of("a", "b"))).isNull();
            assertThat(keySketch(stats, ImmutableList.of("a"))).isNotNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });

    // a delete ends the fallback: the ancestor's statistics no longer bound the table's
    sql("DELETE FROM %s WHERE id < 10", tableName);
    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats)).isEmpty();
            assertThat(keySketch(stats, ImmutableList.of("a"))).isNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  @TestTemplate
  public void testKeySketchOfComputedStatistics() throws Exception {
    // statistics of compute_table_stats are trusted for NDV, so their sketches are served too
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    createTable();
    append(0, 1000);
    SparkActions.get(spark).computeTableStats(table()).columns("a").execute();

    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics stats = scanStatistics(tableName);
            assertThat(groupDistinctCounts(stats)).isEmpty();
            byte[] sketch = keySketch(stats, ImmutableList.of("a"));
            assertThat(estimate(sketch))
                .isEqualTo(
                    stats.columnStats().get(FieldReference.column("a")).distinctCount().getAsLong())
                .isEqualTo(40L);
            assertThat(keySketch(stats, ImmutableList.of("id"))).isNull();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }

  @TestTemplate
  public void testGroupSketchesOfTwoTablesIntersect() throws Exception {
    // the tables share no column name, order or field id: only the key values and types
    setGroups("id+a,k2+k1,k1+k2");
    createTable();
    sql(
        "INSERT INTO %s (id, a) SELECT id, CAST(pmod(id, 40) AS INT) FROM range(0, 30000, 1, 4)",
        tableName);
    sql("CREATE TABLE %s (v STRING, k2 INT, k1 BIGINT) USING iceberg", otherTableName);
    sql(
        "INSERT INTO %s SELECT 'v', CAST(pmod(id, 40) AS INT), id FROM range(20000, 50000, 1, 3)",
        otherTableName);

    long common =
        (long)
            scalarSql(
                "SELECT count(*) FROM (SELECT DISTINCT id, a FROM %s) l JOIN "
                    + "(SELECT DISTINCT k1, k2 FROM %s) r ON l.id = r.k1 AND l.a = r.k2",
                tableName, otherTableName);
    assertThat(common).isEqualTo(10_000L);

    withSQLConf(
        CBO,
        () -> {
          try {
            Statistics left = scanStatistics(tableName);
            Statistics right = scanStatistics(otherTableName);
            assertThat(groupDistinctCounts(left)).containsOnlyKeys(ImmutableList.of("id", "a"));
            assertThat(groupDistinctCounts(right))
                .containsOnlyKeys(ImmutableList.of("k1", "k2"), ImmutableList.of("k2", "k1"));

            byte[] leftKeys = keySketch(left, ImmutableList.of("id", "a"));
            byte[] rightKeys = keySketch(right, ImmutableList.of("k1", "k2"));
            assertThat(intersection(leftKeys, rightKeys)).isBetween(common * 0.9, common * 1.1);

            // the columns' order is part of the key: (a, id) tuples are not (id, a) tuples
            byte[] swapped = keySketch(right, ImmutableList.of("k2", "k1"));
            assertThat(intersection(leftKeys, swapped)).isZero();

            // single-column key sketches intersect the same way
            assertThat(
                    intersection(
                        keySketch(left, ImmutableList.of("id")),
                        keySketch(right, ImmutableList.of("k1"))))
                .isBetween(common * 0.9, common * 1.1);
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
  }
}
