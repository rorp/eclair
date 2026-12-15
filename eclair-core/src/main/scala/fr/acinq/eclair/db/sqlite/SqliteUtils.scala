/*
 * Copyright 2019 ACINQ SAS
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package fr.acinq.eclair.db.sqlite

import fr.acinq.eclair.db.FatalDbError
import fr.acinq.eclair.db.jdbc.JdbcUtils
import grizzled.slf4j.Logging

import java.io.File
import java.nio.channels.FileChannel
import java.nio.file.{Files, StandardOpenOption}
import java.sql.{Connection, DriverManager, SQLException}
import java.util.Properties
import scala.concurrent.duration.FiniteDuration

object SqliteUtils extends JdbcUtils with Logging {

  /**
   * @param busyTimeout_opt must be set if other processes may write to the database, in which case we wait for them
   *                        instead of failing.
   * @param onBusyTimeout   what we do when that timeout is reached.
   */
  def openSqliteFile(directory: File, filename: String, exclusiveLock: Boolean, journalMode: String, syncFlag: String, busyTimeout_opt: Option[FiniteDuration] = None, onBusyTimeout: SQLException => Nothing = FatalDbError.stop): Connection = {
    var sqlite: Connection = null
    try {
      val properties = new Properties()
      // By default, transactions only acquire the write lock on their first write. If they read first, sqlite doesn't wait
      // for the lock and immediately fails if another process holds it: we avoid that by acquiring it from the start.
      if (busyTimeout_opt.nonEmpty) properties.setProperty("transaction_mode", "IMMEDIATE")
      sqlite = DriverManager.getConnection(s"jdbc:sqlite:${new File(directory, filename)}", properties)
      if (exclusiveLock) {
        obtainExclusiveLock(sqlite)
      }
      busyTimeout_opt.foreach(timeout => setBusyTimeout(sqlite, timeout))
      setJournalMode(sqlite, journalMode)
      setSynchronousFlag(sqlite, syncFlag)
      busyTimeout_opt match {
        case Some(timeout) => SqliteBusyRetry(sqlite, timeout, onBusyTimeout)
        case None => sqlite
      }
    } catch {
      case t: Throwable =>
        logger.error("could not create connection to sqlite databases: ", t)
        if (sqlite != null) {
          sqlite.close()
        }
        throw t
    }
  }

  /**
   * Obtain an exclusive lock on a sqlite database. This is useful when we want to make sure that only one process
   * accesses the database file (see https://www.sqlite.org/pragma.html).
   *
   * The lock will be kept until the database is closed, or if the locking mode is explicitly reset.
   */
  def obtainExclusiveLock(sqlite: Connection): Unit = synchronized {
    using(sqlite.createStatement()) { statement =>
      statement.execute("PRAGMA locking_mode = EXCLUSIVE")
      // we have to make a write to actually obtain the lock
      statement.executeUpdate("CREATE TABLE IF NOT EXISTS dummy_table_for_locking (a INTEGER NOT NULL)")
      statement.executeUpdate("INSERT INTO dummy_table_for_locking VALUES (42)")
    }
  }

  /**
   * Set how long we wait when another connection has locked the database, before failing with SQLITE_BUSY. If this isn't
   * called, we use the default value of the jdbc driver.
   * See https://www.sqlite.org/pragma.html#pragma_busy_timeout
   */
  def setBusyTimeout(sqlite: Connection, timeout: FiniteDuration): Unit = {
    using(sqlite.createStatement()) { statement =>
      statement.execute(s"PRAGMA busy_timeout=${timeout.toMillis}")
    }
  }

  /**
   * See https://www.sqlite.org/pragma.html#pragma_journal_mode
   */
  def setJournalMode(sqlite: Connection, mode: String): Unit = {
    using(sqlite.createStatement()) { statement =>
      val res = statement.executeQuery(s"PRAGMA journal_mode=$mode")
      res.next()
      val currentMode = res.getString(1)
      assert(currentMode == mode, s"couldn't activate mode=$mode")
    }
  }

  /**
   * Create a consistent copy of a database using a dedicated connection. Contrary to sqlite's online backup, this reads
   * from a snapshot: it doesn't restart when other processes write to the database, and doesn't block our own writes.
   * See https://www.sqlite.org/lang_vacuum.html#vacuuminto
   */
  def copyDatabase(jdbcUrl: String, destination: File): Unit = {
    // the destination may exist if a previous copy was interrupted, in which case sqlite would refuse to overwrite it
    Files.deleteIfExists(destination.toPath)
    val sqlite = DriverManager.getConnection(jdbcUrl)
    try {
      using(sqlite.prepareStatement("VACUUM INTO ?")) { statement =>
        statement.setString(1, destination.getAbsolutePath)
        statement.execute()
      }
    } finally {
      sqlite.close()
    }
    val channel = FileChannel.open(destination.toPath, StandardOpenOption.WRITE)
    try channel.force(true) finally channel.close()
  }

  /**
   * See https://www.sqlite.org/pragma.html#pragma_synchronous
   */
  def setSynchronousFlag(sqlite: Connection, flag: String): Unit = {
    using(sqlite.createStatement()) { statement =>
      statement.executeUpdate(s"PRAGMA synchronous=$flag")
    }
  }

}
