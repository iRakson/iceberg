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
  private final String createdBy;
  private StatisticsFile written = null;

  private CadenceCommit(
      Table table,
      CadenceTableStats delta,
      String writeOp,
      String branch,
      int lgK,
      String createdBy) {
    this.table = table;
    this.delta = delta;
    this.writeOp = writeOp;
    this.branch = branch;
    this.lgK = lgK;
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
      return Optional.of(new CadenceCommit(table, delta, writeOp, branch, lgK, createdBy));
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

      Optional<CadenceTableStats> stats = statsFor(snapshot);
      if (stats.isEmpty()) {
        return;
      }

      this.written =
          CadenceStatsFiles.write(
              target, snapshot, stats.get(), writeOp, snapshot.parentId(), createdBy);
      if (written != null) {
        target.updateStatistics().setStatistics(written).commit();
        LOG.info(
            "Cadence: statistics for {} snapshot {} ({}, {} rows, {} columns) in {} ms: {}",
            table.name(),
            snapshot.snapshotId(),
            writeOp,
            stats.get().rowCount(),
            stats.get().columns().size(),
            (System.nanoTime() - start) / 1_000_000,
            written.path());
      }
    } catch (RuntimeException e) {
      LOG.warn("Cadence: cannot write statistics for {}; committing without them", table.name(), e);
      deleteWritten();
    }
  }

  private Optional<CadenceTableStats> statsFor(Snapshot snapshot) {
    if (CadenceStatsFiles.OVERWRITE.equals(writeOp) || snapshot.parentId() == null) {
      return Optional.of(delta);
    }

    Snapshot parent = target.snapshot(snapshot.parentId());
    if (parent == null || CadenceStatsFiles.totalRecords(parent) == 0) {
      return Optional.of(delta);
    }

    Optional<CadenceTableStats> base = CadenceStatsFiles.loadForMerge(target, parent);
    if (base.isEmpty()) {
      LOG.info(
          "Cadence: {} snapshot {} has data but no valid statistics; not writing statistics"
              + " for this append",
          table.name(),
          parent.snapshotId());
      return Optional.empty();
    }

    return Optional.of(
        CadenceStatsMerger.combine(ImmutableList.of(base.get(), delta), target.schema(), lgK));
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
