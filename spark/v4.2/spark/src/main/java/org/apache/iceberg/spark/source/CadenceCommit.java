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

import java.util.List;
import java.util.Optional;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Commits a write's data and its Cadence statistics together (design v2, section 7.2).
 *
 * <p>The data update is staged in a transaction (or, for CTAS and RTAS, in the table's own create
 * or replace transaction). Once staged, the new snapshot's statistics are computed from the write's
 * task statistics and the parent snapshot's statistics:
 *
 * <ul>
 *   <li>a full overwrite replaces them;
 *   <li>a partial overwrite (some partitions, or the rows matching a filter) merges onto what is
 *       left of the parent's statistics after the replaced rows are gone. Which rows went is not
 *       known, so sketches and bounds are kept (see {@link CadenceStatsMerger#afterRemoving}); once
 *       the rows replaced since the statistics were last exact exceed a fraction of the table, no
 *       statistics are written;
 *   <li>an append merges onto the parent's statistics: counts add, bounds widen, sketches union. An
 *       append onto a non-empty table without valid statistics ("first contact") writes none: the
 *       rows already in the table were never observed.
 * </ul>
 *
 * <p>The statistics file is added to the same transaction as the data, so there is no extra commit.
 * Statistics never fail or change the write: any failure computing or writing them commits the data
 * alone.
 */
final class CadenceCommit {
  private static final Logger LOG = LoggerFactory.getLogger(CadenceCommit.class);

  private final Table table;
  private final Transaction transaction;
  private final Table target;
  private final CadenceTableStats delta;
  private final String writeOp;
  private final String branch;
  private final int lgK;
  private final double maxReplacedFraction;
  private final String createdBy;
  private StatisticsFile written = null;

  private CadenceCommit(
      Table table,
      CadenceTableStats delta,
      String writeOp,
      String branch,
      int lgK,
      double maxReplacedFraction,
      String createdBy) {
    this.table = table;
    this.delta = delta;
    this.writeOp = writeOp;
    this.branch = branch;
    this.lgK = lgK;
    this.maxReplacedFraction = maxReplacedFraction;
    this.createdBy = createdBy;
    if (table instanceof BaseTransaction.TransactionTable) {
      // CTAS/RTAS: the table is already a transaction's table; stage into that transaction.
      this.transaction = null;
      this.target = table;
    } else {
      this.transaction = table.newTransaction();
      this.target = transaction.table();
    }
  }

  /**
   * Prepares a commit with statistics, or returns empty to commit the plain way: no task collected
   * statistics, or a task failed to.
   */
  static Optional<CadenceCommit> prepare(
      Table table,
      WriterCommitMessage[] messages,
      String writeOp,
      String branch,
      int lgK,
      double maxReplacedFraction,
      String createdBy) {
    try {
      List<CadenceTableStats> taskStats = Lists.newArrayList();
      for (WriterCommitMessage message : messages) {
        CadenceTableStats stats =
            message instanceof SparkWrite.TaskCommit
                ? ((SparkWrite.TaskCommit) message).cadenceStats()
                : null;
        if (stats == null) {
          return Optional.empty();
        } else if (stats.failure() != null) {
          LOG.warn(
              "Cadence: a write task failed to collect statistics for {}; committing without"
                  + " them: {}",
              table.name(),
              stats.failure());
          return Optional.empty();
        }

        taskStats.add(stats);
      }

      if (taskStats.isEmpty()) {
        return Optional.empty();
      }

      long start = System.nanoTime();
      CadenceTableStats delta = CadenceStatsMerger.combine(taskStats, table.schema(), lgK);
      LOG.info(
          "Cadence: combined statistics of {} task(s) for {} ({} rows, {} columns) in {} ms",
          taskStats.size(),
          table.name(),
          delta.rowCount(),
          delta.columns().size(),
          (System.nanoTime() - start) / 1_000_000);
      return Optional.of(
          new CadenceCommit(table, delta, writeOp, branch, lgK, maxReplacedFraction, createdBy));
    } catch (RuntimeException e) {
      LOG.warn(
          "Cadence: cannot combine statistics for {}; committing without them", table.name(), e);
      return Optional.empty();
    }
  }

  /** The table to create the snapshot update from. */
  Table table() {
    return target;
  }

  /**
   * Commits the staged update with the statistics. Exceptions are the data commit's own; a failure
   * only in the statistics is logged and the data is committed without them.
   */
  void commit(SnapshotUpdate<?> update) {
    update.commit();
    attachStatistics();
    if (transaction != null) {
      try {
        transaction.commitTransaction();
      } catch (CommitStateUnknownException e) {
        // The commit may have succeeded and reference the statistics file: keep it.
        throw e;
      } catch (RuntimeException e) {
        deleteWritten();
        throw e;
      }
    }
  }

  private void attachStatistics() {
    try {
      long start = System.nanoTime();
      Snapshot snapshot = SnapshotUtil.latestSnapshot(target, branch);
      if (snapshot == null) {
        return;
      }

      Optional<Merged> merged = statsFor(snapshot);
      if (merged.isEmpty()) {
        return;
      }

      CadenceTableStats stats = merged.get().stats;
      this.written =
          CadenceStatsFiles.write(
              target,
              snapshot,
              stats,
              writeOp,
              snapshot.parentId(),
              merged.get().replacedRows,
              createdBy);
      if (written != null) {
        target.updateStatistics().setStatistics(written).commit();
        LOG.info(
            "Cadence: statistics for {} snapshot {} ({}, {} rows, {} columns) in {} ms: {}",
            table.name(),
            snapshot.snapshotId(),
            writeOp,
            stats.rowCount(),
            stats.columns().size(),
            (System.nanoTime() - start) / 1_000_000,
            written.path());
      }
    } catch (RuntimeException e) {
      LOG.warn("Cadence: cannot write statistics for {}; committing without them", table.name(), e);
      deleteWritten();
    }
  }

  /** A snapshot's statistics and the rows replaced since they were last exact. */
  private static final class Merged {
    private final CadenceTableStats stats;
    private final long replacedRows;

    private Merged(CadenceTableStats stats, long replacedRows) {
      this.stats = stats;
      this.replacedRows = replacedRows;
    }
  }

  private Optional<Merged> statsFor(Snapshot snapshot) {
    if (CadenceStatsFiles.OVERWRITE.equals(writeOp) || snapshot.parentId() == null) {
      return Optional.of(new Merged(delta, 0L));
    }

    Snapshot parent = target.snapshot(snapshot.parentId());
    if (parent == null || CadenceStatsFiles.totalRecords(parent) == 0) {
      return Optional.of(new Merged(delta, 0L));
    }

    Optional<CadenceTableStats> base = CadenceStatsFiles.loadForMerge(target, parent);
    if (base.isEmpty()) {
      LOG.info(
          "Cadence: {} snapshot {} has data but no valid statistics; not writing statistics"
              + " for this {}",
          table.name(),
          parent.snapshotId(),
          writeOp);
      return Optional.empty();
    }

    long replacedRows = CadenceStatsFiles.replacedRows(target, parent);
    CadenceTableStats kept = base.get();
    if (CadenceStatsFiles.PARTIAL_OVERWRITE.equals(writeOp)) {
      // The rows the overwrite removed: what the parent had and the write added, less what is
      // there now.
      long totalRecords = CadenceStatsFiles.totalRecords(snapshot);
      long removedRows = kept.rowCount() + delta.rowCount() - totalRecords;
      if (totalRecords < 0 || removedRows < 0 || removedRows > kept.rowCount()) {
        LOG.info(
            "Cadence: cannot tell how many rows of {} snapshot {} were replaced; not writing"
                + " statistics",
            table.name(),
            parent.snapshotId());
        return Optional.empty();
      }

      replacedRows += removedRows;
      if (replacedRows > maxReplacedFraction * totalRecords) {
        LOG.info(
            "Cadence: {} of the {} rows of {} were replaced since its statistics were last exact;"
                + " not writing statistics",
            replacedRows,
            totalRecords,
            table.name());
        return Optional.empty();
      }

      kept = CadenceStatsMerger.afterRemoving(kept, removedRows);
    }

    return Optional.of(
        new Merged(
            CadenceStatsMerger.combine(ImmutableList.of(kept, delta), target.schema(), lgK),
            replacedRows));
  }

  private void deleteWritten() {
    if (written != null) {
      try {
        table.io().deleteFile(written.path());
      } catch (RuntimeException e) {
        LOG.warn("Cadence: failed to delete statistics file {}", written.path(), e);
      }

      this.written = null;
    }
  }
}
