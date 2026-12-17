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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.actions.ComputeTableStats;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;

public class TestCadenceStats extends TestBaseWithCatalog {

  // 1000 rows: id 0..999; i = id mod 7; s = 's' + (id mod 50), null when id mod 10 = 0;
  // d = 2024-01-01 + (id mod 30); dec = id / 100 with scale 2; b = id is even; db = id / 4.
  private static final String COLUMNS =
      "id BIGINT, i INT, s STRING, d DATE, ts TIMESTAMP, dec DECIMAL(10, 2), "
          + "big DECIMAL(30, 5), f FLOAT, db DOUBLE, b BOOLEAN, bin BINARY";

  @BeforeEach
  public void enableCadence() {
    sql("USE %s", catalogName);
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "true");
  }

  @AfterEach
  public void dropTableAndResetConf() {
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_ENABLED);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_COLUMNS);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_MAX_TASK_SKETCH_BYTES);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_MAX_JOB_SKETCH_BYTES);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_PARTIAL_OVERWRITE);
    spark.conf().unset(SparkSQLProperties.CADENCE_STATS_MAX_REPLACED_FRACTION);
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  private static String rows(long from, long to) {
    return String.format(
        "SELECT id, CAST(pmod(id, 7) AS INT) AS i, "
            + "IF(pmod(id, 10) = 0, NULL, concat('s', CAST(pmod(id, 50) AS STRING))) AS s, "
            + "date_add(DATE '2024-01-01', CAST(pmod(id, 30) AS INT)) AS d, "
            + "timestamp_micros(id * 1000000) AS ts, "
            + "CAST(id / 100 AS DECIMAL(10, 2)) AS dec, "
            + "CAST(id AS DECIMAL(30, 5)) AS big, "
            + "CAST(id AS FLOAT) AS f, "
            + "CAST(id AS DOUBLE) / 4 AS db, "
            + "pmod(id, 2) = 0 AS b, "
            + "CAST(CAST(pmod(id, 13) AS STRING) AS BINARY) AS bin "
            + "FROM range(%d, %d, 1, 4)",
        from, to);
  }

  private void createTable() {
    sql("CREATE TABLE %s (%s) USING iceberg", tableName, COLUMNS);
  }

  private void append(long from, long to) {
    sql("INSERT INTO %s %s", tableName, rows(from, to));
  }

  private Table table() {
    try {
      return Spark3Util.loadIcebergTable(spark, tableName);
    } catch (NoSuchTableException | ParseException e) {
      throw new IllegalStateException(e);
    }
  }

  private CadenceTableStats statsOf(Table table, Snapshot snapshot) {
    Optional<CadenceTableStats> stats = CadenceStatsFiles.loadForMerge(table, snapshot);
    assertThat(stats).as("statistics for snapshot %s", snapshot.snapshotId()).isPresent();
    return stats.get();
  }

  private static CadenceColumnStats column(Table table, CadenceTableStats stats, String name) {
    return stats.columns().get(table.schema().findField(name).fieldId());
  }

  private static Object lower(Table table, CadenceColumnStats column, String name) {
    Type type = table.schema().findType(name);
    return Conversions.fromByteBuffer(type, ByteBuffer.wrap(column.lower()));
  }

  private static Object upper(Table table, CadenceColumnStats column, String name) {
    Type type = table.schema().findType(name);
    return Conversions.fromByteBuffer(type, ByteBuffer.wrap(column.upper()));
  }

  private static long ndv(CadenceColumnStats column) {
    return CadenceStatsMerger.estimate(column.sketch());
  }

  @TestTemplate
  public void testAppendWritesStatisticsInTheSameCommit() throws Exception {
    createTable();
    append(0, 1000);

    Table table = table();
    Snapshot snapshot = table.currentSnapshot();
    assertThat(table.snapshots()).hasSize(1);
    StatisticsFile file = CadenceStatsFiles.fileFor(table, snapshot).orElseThrow();
    assertThat(file.blobMetadata())
        .filteredOn(blob -> blob.type().equals(StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1))
        .hasSize(11)
        .allSatisfy(blob -> assertThat(blob.properties()).containsKey("ndv"));
    BlobMetadata cadence =
        file.blobMetadata().stream()
            .filter(blob -> blob.type().equals(CadenceStatsFiles.CADENCE_BLOB_TYPE))
            .findFirst()
            .orElseThrow();
    assertThat(cadence.properties())
        .containsEntry(CadenceStatsFiles.ROW_COUNT_PROPERTY, "1000")
        .containsEntry(CadenceStatsFiles.WRITE_OP_PROPERTY, CadenceStatsFiles.APPEND)
        .containsEntry(CadenceStatsFiles.BASE_SNAPSHOT_PROPERTY, "none");

    CadenceTableStats stats = statsOf(table, snapshot);
    assertThat(stats.rowCount()).isEqualTo(1000L);

    CadenceColumnStats id = column(table, stats, "id");
    assertThat(id.nullCount()).isZero();
    assertThat(id.nonNullCount()).isEqualTo(1000L);
    assertThat(lower(table, id, "id")).isEqualTo(0L);
    assertThat(upper(table, id, "id")).isEqualTo(999L);
    assertThat(ndv(id)).isEqualTo(1000L);

    CadenceColumnStats intCol = column(table, stats, "i");
    assertThat(ndv(intCol)).isEqualTo(7L);
    assertThat(lower(table, intCol, "i")).isEqualTo(0);
    assertThat(upper(table, intCol, "i")).isEqualTo(6);

    CadenceColumnStats strCol = column(table, stats, "s");
    assertThat(strCol.nullCount()).isEqualTo(100L);
    assertThat(strCol.nonNullCount()).isEqualTo(900L);
    assertThat(ndv(strCol)).isEqualTo(45L);
    assertThat(strCol.lower()).as("no string bounds").isNull();
    assertThat(strCol.maxLen()).isEqualTo(3L);
    // 's1'..'s9' (2 bytes) and 36 values 's11'..'s49' (3 bytes), 20 rows each
    assertThat(strCol.sumLen()).isEqualTo(9 * 20 * 2 + 36 * 20 * 3);

    CadenceColumnStats dateCol = column(table, stats, "d");
    assertThat(ndv(dateCol)).isEqualTo(30L);
    assertThat(lower(table, dateCol, "d")).isEqualTo(19723); // 2024-01-01
    assertThat(upper(table, dateCol, "d")).isEqualTo(19723 + 29);

    CadenceColumnStats dec = column(table, stats, "dec");
    assertThat(lower(table, dec, "dec")).isEqualTo(new BigDecimal("0.00"));
    assertThat(upper(table, dec, "dec")).isEqualTo(new BigDecimal("9.99"));
    assertThat(ndv(dec)).isEqualTo(1000L);

    CadenceColumnStats big = column(table, stats, "big");
    assertThat(upper(table, big, "big")).isEqualTo(new BigDecimal("999.00000"));
    assertThat(ndv(big)).isEqualTo(1000L);

    CadenceColumnStats boolCol = column(table, stats, "b");
    assertThat(ndv(boolCol)).isEqualTo(2L);
    assertThat(lower(table, boolCol, "b")).isEqualTo(false);
    assertThat(upper(table, boolCol, "b")).isEqualTo(true);

    assertThat(upper(table, column(table, stats, "db"), "db")).isEqualTo(999 / 4.0);
    assertThat(upper(table, column(table, stats, "f"), "f")).isEqualTo(999f);
    assertThat(upper(table, column(table, stats, "ts"), "ts")).isEqualTo(999_000_000L);
    assertThat(ndv(column(table, stats, "bin"))).isEqualTo(13L);
  }

  @TestTemplate
  public void testSketchesMatchComputeTableStats() throws Exception {
    createTable();
    append(0, 1000);

    Table table = table();
    Snapshot snapshot = table.currentSnapshot();
    CadenceTableStats ours = statsOf(table, snapshot);

    ComputeTableStats.Result result = SparkActions.get(spark).computeTableStats(table).execute();
    assertThat(result.statisticsFile().snapshotId()).isEqualTo(snapshot.snapshotId());
    table.refresh();
    CadenceTableStats theirs = statsOf(table, snapshot);

    for (Types.NestedField field : table.schema().columns()) {
      byte[] mine = ours.columns().get(field.fieldId()).sketch();
      byte[] other = theirs.columns().get(field.fieldId()).sketch();
      long expected = CadenceStatsMerger.estimate(other);
      // Same hashing: our sketch counts the same values, and the union adds none.
      assertThat(CadenceStatsMerger.estimate(mine)).as(field.name()).isEqualTo(expected);
      assertThat(CadenceStatsMerger.estimate(CadenceStatsMerger.union(List.of(mine, other), 12)))
          .as("union for %s", field.name())
          .isEqualTo(expected);
    }
  }

  @TestTemplate
  public void testAppendMergesOntoParentStatistics() throws Exception {
    createTable();
    append(0, 1000);
    append(500, 1500);

    Table table = table();
    Snapshot snapshot = table.currentSnapshot();
    StatisticsFile file = CadenceStatsFiles.fileFor(table, snapshot).orElseThrow();
    assertThat(CadenceStatsFiles.isValid(snapshot, file)).isTrue();

    CadenceTableStats stats = statsOf(table, snapshot);
    assertThat(stats.rowCount()).isEqualTo(2000L);
    CadenceColumnStats id = column(table, stats, "id");
    assertThat(id.nonNullCount()).isEqualTo(2000L);
    assertThat(ndv(id)).isEqualTo(1500L);
    assertThat(lower(table, id, "id")).isEqualTo(0L);
    assertThat(upper(table, id, "id")).isEqualTo(1499L);
    assertThat(column(table, stats, "s").nullCount()).isEqualTo(200L);
    assertThat(ndv(column(table, stats, "i"))).isEqualTo(7L);
  }

  @TestTemplate
  public void testOverwriteReplacesStatistics() throws Exception {
    createTable();
    append(0, 1000);
    sql("INSERT OVERWRITE %s %s", tableName, rows(5000, 5100));

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.rowCount()).isEqualTo(100L);
    CadenceColumnStats id = column(table, stats, "id");
    assertThat(ndv(id)).isEqualTo(100L);
    assertThat(lower(table, id, "id")).isEqualTo(5000L);
    assertThat(upper(table, id, "id")).isEqualTo(5099L);
  }

  @TestTemplate
  public void testFirstContactWritesNoStatistics() throws Exception {
    createTable();
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    append(0, 1000);
    assertThat(table().statisticsFiles()).isEmpty();

    // The rows already in the table were never observed: an append cannot know the table.
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "true");
    append(1000, 2000);
    assertThat(table().statisticsFiles()).isEmpty();

    // A full overwrite observes everything.
    sql("INSERT OVERWRITE %s %s", tableName, rows(0, 10));
    Table table = table();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(10L);
  }

  @TestTemplate
  public void testAppendMergesOntoComputedSketches() throws Exception {
    createTable();
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    append(0, 1000);
    SparkActions.get(spark).computeTableStats(table()).execute();

    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "true");
    append(500, 1500);

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.rowCount()).isEqualTo(2000L);
    CadenceColumnStats id = column(table, stats, "id");
    assertThat(ndv(id)).isEqualTo(1500L);
    assertThat(id.hasCounts()).as("the base had no counts").isFalse();
  }

  @TestTemplate
  public void testCreateAndReplaceTableAsSelect() throws Exception {
    sql("CREATE TABLE %s USING iceberg AS %s", tableName, rows(0, 300));
    Table table = table();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(300L);

    sql("REPLACE TABLE %s USING iceberg AS %s", tableName, rows(0, 40));
    table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.rowCount()).isEqualTo(40L);
    assertThat(ndv(column(table, stats, "id"))).isEqualTo(40L);
  }

  @TestTemplate
  public void testDataFrameWrites() throws Exception {
    spark.sql(rows(0, 200)).writeTo(tableName).using("iceberg").create();
    spark.sql(rows(200, 300)).writeTo(tableName).append();
    Table table = table();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(300L);

    spark.sql(rows(0, 50)).writeTo(tableName).overwrite(org.apache.spark.sql.functions.lit(true));
    table = table();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(50L);
  }

  @TestTemplate
  public void testPartitionedTable() throws Exception {
    sql("CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (d)", tableName, COLUMNS);
    append(0, 1000);
    append(1000, 1500);

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.rowCount()).isEqualTo(1500L);
    assertThat(ndv(column(table, stats, "d"))).isEqualTo(30L);
    assertThat(ndv(column(table, stats, "id"))).isEqualTo(1500L);

    // Replacing some partitions does not give the table's statistics.
    spark.conf().set("spark.sql.sources.partitionOverwriteMode", "dynamic");
    try {
      sql("INSERT OVERWRITE %s %s", tableName, rows(0, 10));
    } finally {
      spark.conf().unset("spark.sql.sources.partitionOverwriteMode");
    }

    table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
  }

  // The rows of one day (a partition of the tables below): ids from, from + 30, ...
  private static String firstDayRows(long from, long to) {
    return String.format("SELECT * FROM (%s) WHERE d = DATE '2024-01-01'", rows(from, to));
  }

  private void overwriteFirstDay(long from, long to) {
    spark.conf().set("spark.sql.sources.partitionOverwriteMode", "dynamic");
    try {
      sql("INSERT OVERWRITE %s %s", tableName, firstDayRows(from, to));
    } finally {
      spark.conf().unset("spark.sql.sources.partitionOverwriteMode");
    }
  }

  @TestTemplate
  public void testPartitionOverwriteKeepsStatistics() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_PARTIAL_OVERWRITE, "true");
    sql("CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (d)", tableName, COLUMNS);
    append(0, 1000);
    // The first day has the 34 ids 0, 30, ..., 990; replace them by the 10 ids 3000, ..., 3270.
    overwriteFirstDay(3000, 3300);

    Table table = table();
    Snapshot snapshot = table.currentSnapshot();
    assertThat(sql("SELECT count(*) FROM %s", tableName).get(0)[0]).isEqualTo(976L);
    CadenceTableStats stats = statsOf(table, snapshot);
    assertThat(stats.rowCount()).isEqualTo(976L);
    assertThat(CadenceStatsFiles.replacedRows(table, snapshot)).isEqualTo(34L);
    // Distinct counts still include the replaced rows: never too low.
    CadenceColumnStats id = column(table, stats, "id");
    assertThat(ndv(id)).isEqualTo(1010L);
    assertThat(lower(table, id, "id")).isEqualTo(0L);
    assertThat(upper(table, id, "id")).isEqualTo(3270L);
    assertThat(ndv(column(table, stats, "d"))).isEqualTo(30L);
    // Counts describe the table's rows: nulls of the 966 rows kept are scaled from the 100 in
    // 1000 before, and all 10 new rows (ids that are multiples of 10) have a null s.
    CadenceColumnStats s = column(table, stats, "s");
    assertThat(s.nullCount()).isEqualTo(97L + 10L);
    assertThat(s.nullCount() + s.nonNullCount()).isEqualTo(976L);

    // The scan is served them.
    withSQLConf(
        ImmutableMap.of(SQLConf.CBO_ENABLED().key(), "true"),
        () -> {
          Statistics served = scanStatistics();
          assertThat(served.numRows().getAsLong()).isEqualTo(976L);
          assertThat(colStats(served, "id").distinctCount().getAsLong()).isEqualTo(976L);
          assertThat(colStats(served, "id").max()).contains(3270L);
        });

    // An append merges onto them and keeps the count of replaced rows.
    append(5000, 5100);
    table = table();
    stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.rowCount()).isEqualTo(1076L);
    assertThat(ndv(column(table, stats, "id"))).isEqualTo(1110L);
    assertThat(CadenceStatsFiles.replacedRows(table, table.currentSnapshot())).isEqualTo(34L);
  }

  @TestTemplate
  public void testPartitionOverwritesStopKeepingStatisticsPastTheLimit() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_PARTIAL_OVERWRITE, "true");
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_REPLACED_FRACTION, "0.05");
    sql("CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (d)", tableName, COLUMNS);
    append(0, 1000);
    // 34 of 1000 rows replaced: within 5%.
    overwriteFirstDay(0, 1000);
    Table table = table();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(1000L);
    assertThat(ndv(column(table, statsOf(table, table.currentSnapshot()), "id"))).isEqualTo(1000L);

    // 68 replaced by now: over it.
    overwriteFirstDay(0, 1000);
    table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
    withSQLConf(
        ImmutableMap.of(SQLConf.CBO_ENABLED().key(), "true"),
        () -> assertThat(scanStatistics().columnStats()).isEmpty());
  }

  @TestTemplate
  public void testOverwriteByFilterKeepsStatistics() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_PARTIAL_OVERWRITE, "true");
    sql("CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (d)", tableName, COLUMNS);
    append(0, 1000);
    spark
        .sql(firstDayRows(3000, 3300))
        .writeTo(tableName)
        .overwrite(functions.col("d").equalTo(functions.lit(java.sql.Date.valueOf("2024-01-01"))));

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.rowCount()).isEqualTo(976L);
    assertThat(ndv(column(table, stats, "id"))).isEqualTo(1010L);
    assertThat(CadenceStatsFiles.replacedRows(table, table.currentSnapshot())).isEqualTo(34L);
  }

  @TestTemplate
  public void testPartitionOverwriteOntoNoStatisticsWritesNone() throws Exception {
    sql("CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (d)", tableName, COLUMNS);
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    append(0, 1000);
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "true");
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_PARTIAL_OVERWRITE, "true");
    overwriteFirstDay(3000, 3300);

    Table table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
  }

  @TestTemplate
  public void testDynamicOverwriteOfUnpartitionedTable() throws Exception {
    createTable();
    append(0, 1000);
    spark.conf().set("spark.sql.sources.partitionOverwriteMode", "dynamic");
    try {
      sql("INSERT OVERWRITE %s %s", tableName, rows(0, 10));
    } finally {
      spark.conf().unset("spark.sql.sources.partitionOverwriteMode");
    }

    Table table = table();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(10L);
  }

  @TestTemplate
  public void testRowLevelOperationsWriteNoStatistics() throws Exception {
    createTable();
    append(0, 1000);
    sql("DELETE FROM %s WHERE id < 10", tableName);

    Table table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
    // ... and an append after it cannot merge onto anything.
    append(1000, 1100);
    table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
  }

  @TestTemplate
  public void testDisabledWritesNothing() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    createTable();
    append(0, 100);
    sql("INSERT OVERWRITE %s %s", tableName, rows(0, 10));
    assertThat(table().statisticsFiles()).isEmpty();
  }

  @TestTemplate
  public void testSelectedColumns() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_COLUMNS, "ID, d");
    createTable();
    append(0, 100);

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    assertThat(stats.columns().keySet())
        .containsExactlyInAnyOrder(
            table.schema().findField("id").fieldId(), table.schema().findField("d").fieldId());
  }

  @TestTemplate
  public void testTaskSketchBudget() throws Exception {
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_TASK_SKETCH_BYTES, "16k");
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_JOB_SKETCH_BYTES, "16k");
    createTable();
    sql("INSERT INTO %s %s", tableName, rows(0, 100_000).replace(", 4)", ", 1)"));

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    long ids = ndv(column(table, stats, "id"));
    assertThat(ids).isBetween(85_000L, 115_000L);
    assertThat(column(table, stats, "id").sketch().length).isLessThan(16 * 1024);
  }

  @TestTemplate
  public void testJobSketchBudgetKeepsFullSketches() throws Exception {
    // A one-task write may use the whole job budget: sketches keep their full size and accuracy.
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_MAX_TASK_SKETCH_BYTES, "16k");
    createTable();
    sql("INSERT INTO %s %s", tableName, rows(0, 100_000).replace(", 4)", ", 1)"));

    Table table = table();
    CadenceTableStats stats = statsOf(table, table.currentSnapshot());
    CadenceColumnStats id = column(table, stats, "id");
    assertThat(id.sketch().length).isGreaterThan(16 * 1024);
    assertThat(ndv(id)).isBetween(96_000L, 104_000L);
  }

  @TestTemplate
  public void testStaleLineageIsNotTrusted() throws Exception {
    createTable();
    append(0, 100);
    append(100, 200);

    // Register statistics whose base is not the snapshot's parent, as a commit retried after a
    // concurrent commit would.
    Table table = table();
    Snapshot snapshot = table.currentSnapshot();
    CadenceTableStats stats = statsOf(table, snapshot);
    StatisticsFile stale =
        CadenceStatsFiles.write(
            table, snapshot, stats, CadenceStatsFiles.APPEND, 12345L, 0L, "test");
    table.updateStatistics().setStatistics(stale).commit();
    table.refresh();

    assertThat(CadenceStatsFiles.isValid(snapshot, stale)).isFalse();
    assertThat(CadenceStatsFiles.loadForMerge(table, snapshot)).isEmpty();
    append(200, 300);
    table = table();
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
  }

  private Statistics scanStatistics() {
    SparkScanBuilder builder =
        new SparkScanBuilder(spark, table(), CaseInsensitiveStringMap.empty());
    return ((SparkScan) builder.build()).estimateStatistics();
  }

  private ColumnStatistics colStats(Statistics stats, String name) {
    return stats.columnStats().get(FieldReference.column(name));
  }

  @TestTemplate
  public void testScanReportsColumnStatistics() throws Exception {
    createTable();
    append(0, 1000);

    Map<String, String> cbo = ImmutableMap.of(SQLConf.CBO_ENABLED().key(), "true");
    withSQLConf(
        cbo,
        () -> {
          Statistics stats = scanStatistics();
          assertThat(stats.numRows().getAsLong()).isEqualTo(1000L);

          ColumnStatistics id = colStats(stats, "id");
          assertThat(id.distinctCount().getAsLong()).isEqualTo(1000L);
          assertThat(id.nullCount().getAsLong()).isZero();
          assertThat(id.min()).contains(0L);
          assertThat(id.max()).contains(999L);
          assertThat(id.avgLen().getAsLong()).isEqualTo(8L);

          ColumnStatistics strCol = colStats(stats, "s");
          assertThat(strCol.distinctCount().getAsLong()).isEqualTo(45L);
          assertThat(strCol.nullCount().getAsLong()).isEqualTo(100L);
          assertThat(strCol.min()).isEmpty();
          assertThat(strCol.avgLen().getAsLong()).isEqualTo(3L);
          assertThat(strCol.maxLen().getAsLong()).isEqualTo(3L);

          assertThat(colStats(stats, "d").min()).contains(19723);
          assertThat(colStats(stats, "dec").max()).contains(Decimal.apply(new BigDecimal("9.99")));
          assertThat(colStats(stats, "b").max()).contains(true);
        });

    // Without CBO or plan statistics, nothing is reported.
    assertThat(scanStatistics().columnStats()).isEmpty();
  }

  @TestTemplate
  public void testScanFallsBackToAncestorAfterAppends() throws Exception {
    createTable();
    append(0, 1000);
    spark.conf().set(SparkSQLProperties.CADENCE_STATS_ENABLED, "false");
    append(1000, 2000);

    Map<String, String> cbo = ImmutableMap.of(SQLConf.CBO_ENABLED().key(), "true");
    withSQLConf(
        cbo,
        () -> {
          Statistics stats = scanStatistics();
          assertThat(stats.numRows().getAsLong()).isEqualTo(2000L);
          ColumnStatistics id = colStats(stats, "id");
          assertThat(id.distinctCount().getAsLong()).as("ancestor's NDV").isEqualTo(1000L);
          assertThat(id.min()).as("bounds are stale after an append").isEmpty();
          assertThat(colStats(stats, "s").nullCount().getAsLong()).isEqualTo(200L);
        });

    withSQLConf(
        ImmutableMap.of(
            SQLConf.CBO_ENABLED().key(),
            "true",
            SparkSQLProperties.CADENCE_STATS_MAX_SNAPSHOT_LAG,
            "0"),
        () -> assertThat(scanStatistics().columnStats()).isEmpty());

    sql("DELETE FROM %s WHERE id < 10", tableName);
    withSQLConf(cbo, () -> assertThat(scanStatistics().columnStats()).isEmpty());
  }

  @TestTemplate
  public void testServedStatisticsAreCappedByScanRows() throws Exception {
    createTable();
    append(0, 1000);

    withSQLConf(
        ImmutableMap.of(SQLConf.CBO_ENABLED().key(), "true"),
        () -> {
          SparkScanBuilder builder =
              new SparkScanBuilder(spark, table(), CaseInsensitiveStringMap.empty());
          builder.pushPredicates(
              new org.apache.spark.sql.connector.expressions.filter.Predicate[] {
                new org.apache.spark.sql.connector.expressions.filter.Predicate(
                    "<",
                    new org.apache.spark.sql.connector.expressions.Expression[] {
                      FieldReference.apply("id"),
                      org.apache.spark.sql.connector.expressions.LiteralValue.apply(
                          0L, org.apache.spark.sql.types.DataTypes.LongType)
                    })
              });
          Statistics stats = ((SparkScan) builder.build()).estimateStatistics();
          assertThat(stats.numRows().getAsLong()).isZero();
          assertThat(colStats(stats, "id").distinctCount().getAsLong()).isZero();
        });
  }

  private Statistics statisticsOfIdsBelow(long bound) {
    SparkScanBuilder builder =
        new SparkScanBuilder(spark, table(), CaseInsensitiveStringMap.empty());
    builder.pushPredicates(
        new org.apache.spark.sql.connector.expressions.filter.Predicate[] {
          new org.apache.spark.sql.connector.expressions.filter.Predicate(
              "<",
              new org.apache.spark.sql.connector.expressions.Expression[] {
                FieldReference.apply("id"),
                org.apache.spark.sql.connector.expressions.LiteralValue.apply(
                    bound, org.apache.spark.sql.types.DataTypes.LongType)
              })
        });
    return ((SparkScan) builder.build()).estimateStatistics();
  }

  @TestTemplate
  public void testPrunedScanReportsTheBoundsOfItsFiles() throws Exception {
    // ten partitions of a hundred ids
    sql(
        "CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (truncate(100, id))",
        tableName, COLUMNS);
    append(0, 600);
    append(600, 1000);

    Map<String, String> tableBounds =
        ImmutableMap.of(
            SQLConf.CBO_ENABLED().key(),
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "true");
    withSQLConf(
        tableBounds,
        () -> {
          Statistics stats = statisticsOfIdsBelow(200L);
          assertThat(stats.numRows().getAsLong()).isEqualTo(200L);
          // the bounds of the table, though the scan reads a fifth of it
          assertThat(colStats(stats, "ts").max()).contains(999_000_000L);
        });

    withSQLConf(
        ImmutableMap.<String, String>builder()
            .putAll(tableBounds)
            .put(SparkSQLProperties.CADENCE_STATS_SCAN_BOUNDS, "true")
            .build(),
        () -> {
          Statistics stats = statisticsOfIdsBelow(200L);
          assertThat(stats.numRows().getAsLong()).isEqualTo(200L);
          assertThat(colStats(stats, "id").min()).contains(0L);
          assertThat(colStats(stats, "id").max()).contains(199L);
          assertThat(colStats(stats, "ts").min()).contains(0L);
          assertThat(colStats(stats, "ts").max()).contains(199_000_000L);
          // the planned tasks carry the metrics of the columns runtime filters can use, which
          // floating point columns are not: these keep the bounds of the table
          assertThat(colStats(stats, "db").max()).contains(999 / 4.0d);
          assertThat(colStats(stats, "id").nullCount().getAsLong()).isZero();
          // strings keep the statistics of the table, scaled
          assertThat(colStats(stats, "s").min()).isEmpty();
          assertThat(colStats(stats, "s").nullCount().getAsLong()).isEqualTo(20L);

          // a scan of all files is told what the table statistics hold
          Statistics all = scanStatistics();
          assertThat(all.numRows().getAsLong()).isEqualTo(1000L);
          assertThat(colStats(all, "id").distinctCount().getAsLong()).isEqualTo(1000L);
        });

    // without file metrics in the planned tasks nothing changes
    withSQLConf(
        ImmutableMap.of(
            SQLConf.CBO_ENABLED().key(),
            "true",
            SparkSQLProperties.RUNTIME_FILTER_FILE_METRICS_ENABLED,
            "false",
            SparkSQLProperties.CADENCE_STATS_SCAN_BOUNDS,
            "true"),
        () -> assertThat(colStats(statisticsOfIdsBelow(200L), "ts").max()).contains(999_000_000L));
  }

  @TestTemplate
  public void testStatisticsFileHasStandardBlobsForOtherEngines() throws Exception {
    createTable();
    append(0, 1000);
    Table table = table();
    StatisticsFile file = CadenceStatsFiles.fileFor(table, table.currentSnapshot()).orElseThrow();
    Map<Integer, String> ndvs =
        ImmutableMap.copyOf(
            file.blobMetadata().stream()
                .filter(b -> b.type().equals(StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1))
                .collect(
                    java.util.stream.Collectors.toMap(
                        b -> b.fields().get(0), b -> b.properties().get("ndv"))));
    assertThat(ndvs.get(table.schema().findField("id").fieldId())).isEqualTo("1000");
    assertThat(ndvs.get(table.schema().findField("i").fieldId())).isEqualTo("7");
    assertThat(ImmutableList.copyOf(ndvs.keySet())).hasSize(11);
  }

  /** A copy of the table whose operations are a Mockito spy, for injecting failures. */
  private Table withSpiedOperations(Table table, TableOperations ops) {
    return new BaseTable(ops, table.name());
  }

  private void appendThroughManualSource(String name, Table table, long from, long to) {
    ManualSource.setTable(name, new SparkTable(table));
    spark
        .sql(rows(from, to))
        .write()
        .format("org.apache.iceberg.spark.source.ManualSource")
        .option(ManualSource.TABLE_NAME, name)
        .mode(SaveMode.Append)
        .save(tableName);
  }

  @TestTemplate
  public void testCommitStateUnknownKeepsStatistics() throws Exception {
    createTable();
    append(0, 100);

    // The commit succeeds, but its outcome is reported as unknown.
    TableOperations ops = spy(((HasTableOperations) table()).operations());
    doAnswer(
            commit -> {
              commit.callRealMethod();
              throw new CommitStateUnknownException(new RuntimeException("Unknown"));
            })
        .when(ops)
        .commit(any(), any());

    Table spied = withSpiedOperations(table(), ops);
    assertThatThrownBy(() -> appendThroughManualSource("cadence_unknown", spied, 100, 200))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageContaining("Unknown");

    // The data and its statistics were committed, and the statistics file was kept.
    Table table = table();
    assertThat(table.snapshots()).hasSize(2);
    StatisticsFile file = CadenceStatsFiles.fileFor(table, table.currentSnapshot()).orElseThrow();
    assertThat(table.io().newInputFile(file.path()).exists()).isTrue();
    assertThat(statsOf(table, table.currentSnapshot()).rowCount()).isEqualTo(200L);
  }

  @TestTemplate
  public void testStatisticsFailureDoesNotFailTheWrite() throws Exception {
    createTable();
    append(0, 100);

    // Writing the statistics file fails; the data must still be committed, without statistics.
    TableOperations ops = spy(((HasTableOperations) table()).operations());
    doAnswer(
            location -> {
              if (location.<String>getArgument(0).endsWith(".stats")) {
                throw new IllegalStateException("statistics are broken");
              }
              return location.callRealMethod();
            })
        .when(ops)
        .metadataFileLocation(anyString());

    appendThroughManualSource("cadence_broken", withSpiedOperations(table(), ops), 100, 200);

    Table table = table();
    assertThat(table.snapshots()).hasSize(2);
    assertThat(CadenceStatsFiles.fileFor(table, table.currentSnapshot())).isEmpty();
    assertThat(scalarSql("SELECT count(*) FROM %s", tableName)).isEqualTo(200L);
  }
}
