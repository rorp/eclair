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

package fr.acinq.eclair.db

import com.typesafe.config.ConfigFactory
import fr.acinq.eclair.channel.CMD_FULFILL_HTLC
import fr.acinq.eclair.db.Databases.JdbcUrlChanged
import fr.acinq.eclair.db.jdbc.JdbcUtils
import fr.acinq.eclair.db.sqlite.{SqliteBusyRetry, SqliteChannelsDb, SqliteLockFile}
import fr.acinq.eclair.db.sqlite.SqliteLockFile.AlreadyLocked
import fr.acinq.eclair.db.sqlite.SqliteUtils.{getVersion, setVersion, using}
import fr.acinq.eclair.wire.internal.channel.ChannelCodecsSpec
import fr.acinq.eclair.{TestDatabases, TestUtils, randomBytes32}
import org.scalatest.funsuite.AnyFunSuite
import org.sqlite.{SQLiteConnection, Function => SqliteFunction}

import java.io.{File, StringReader}
import java.nio.file.Files
import java.sql.{Connection, DriverManager, SQLException, SQLFeatureNotSupportedException}
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, Future, blocking}
import scala.sys.process.Process

class SqliteUtilsSpec extends AnyFunSuite {

  test("using with auto-commit disabled") {
    val conn = TestDatabases.sqliteInMemory()

    using(conn.createStatement()) { statement =>
      statement.executeUpdate("CREATE TABLE utils_test (id INTEGER NOT NULL PRIMARY KEY, updated_at INTEGER)")
      statement.executeUpdate("INSERT INTO utils_test VALUES (1, 1)")
      statement.executeUpdate("INSERT INTO utils_test VALUES (2, 2)")
    }

    using(conn.createStatement()) { statement =>
      val results = statement.executeQuery("SELECT * FROM utils_test ORDER BY id")
      assert(results.next())
      assert(results.getLong("id") == 1)
      assert(results.next())
      assert(results.getLong("id") == 2)
      assert(!results.next())
    }

    assertThrows[SQLException](JdbcUtils.using(conn.createStatement(), inTransaction = true) { statement =>
      statement.executeUpdate("INSERT INTO utils_test VALUES (3, 3)")
      statement.executeUpdate("INSERT INTO utils_test VALUES (1, 3)") // should throw (primary key violation)
    })

    using(conn.createStatement()) { statement =>
      val results = statement.executeQuery("SELECT * FROM utils_test ORDER BY id")
      assert(results.next())
      assert(results.getLong("id") == 1)
      assert(results.next())
      assert(results.getLong("id") == 2)
      assert(!results.next())
    }

    using(conn.createStatement(), inTransaction = true) { statement =>
      statement.executeUpdate("INSERT INTO utils_test VALUES (3, 3)")
      statement.executeUpdate("INSERT INTO utils_test VALUES (4, 4)")
    }

    using(conn.createStatement()) { statement =>
      val results = statement.executeQuery("SELECT * FROM utils_test ORDER BY id")
      assert(results.next())
      assert(results.getLong("id") == 1)
      assert(results.next())
      assert(results.getLong("id") == 2)
      assert(results.next())
      assert(results.getLong("id") == 3)
      assert(results.next())
      assert(results.getLong("id") == 4)
      assert(!results.next())
    }
  }

  test("jdbc url check") {
    val datadir = new File(TestUtils.BUILD_DIRECTORY, s"sqlite_test_${UUID.randomUUID()}")
    datadir.mkdirs()
    val jdbcUrlPath = new File(datadir, "last_jdbcurl")

    // first start : write to file
    val db1 = Databases.sqlite(datadir, Some(jdbcUrlPath))
    db1.channels.sqlite.close()

    assert(Files.readString(jdbcUrlPath.toPath).trim == "sqlite")

    // 2nd start : no-op
    val db2 = Databases.sqlite(datadir, Some(jdbcUrlPath))
    db2.channels.sqlite.close()

    // we modify the file
    Files.writeString(jdbcUrlPath.toPath, "postgres")

    // boom
    intercept[JdbcUrlChanged] {
      Databases.sqlite(datadir, Some(jdbcUrlPath))
    }
  }

  private def createDatadir(): File = {
    val datadir = new File(TestUtils.BUILD_DIRECTORY, s"sqlite_test_${UUID.randomUUID()}")
    datadir.mkdirs()
    datadir
  }

  private def countChannels(datadir: File): Int = {
    val conn = DriverManager.getConnection(s"jdbc:sqlite:${new File(datadir, "eclair.sqlite")}")
    try {
      using(conn.createStatement()) { statement =>
        statement.execute("PRAGMA busy_timeout=100")
        val results = statement.executeQuery("SELECT COUNT(*) FROM local_channels")
        results.next()
        results.getInt(1)
      }
    } finally {
      conn.close()
    }
  }

  test("exclusive lock on the database file (default)") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None)
    assert(db.lockFile_opt.isEmpty)
    assert(!new File(datadir, "eclair.sqlite.lock").exists())
    // other connections cannot access the database
    assertThrows[SQLException](countChannels(datadir))
    assertThrows[SQLException](Databases.sqlite(datadir, None))
    assertThrows[SQLException](Databases.sqlite(datadir, None, exclusiveLock = false))
    db.channels.sqlite.close()
  }

  test("exclusive lock on a separate file") {
    val datadir = createDatadir()
    val db1 = Databases.sqlite(datadir, None, exclusiveLock = false)
    // other connections can read the database, including the latest updates
    assert(countChannels(datadir) == 0)
    db1.channels.addOrUpdateChannel(ChannelCodecsSpec.normal)
    assert(countChannels(datadir) == 1)
    // but another eclair instance cannot use it, regardless of its configuration
    assertThrows[AlreadyLocked](Databases.sqlite(datadir, None, exclusiveLock = false))
    assertThrows[AlreadyLocked](Databases.sqlite(datadir, None, exclusiveLock = false)) // a failed attempt doesn't release the lock
    assertThrows[SQLException](Databases.sqlite(datadir, None))
    // we can restart once the lock has been released, with either configuration
    db1.channels.sqlite.close()
    db1.lockFile_opt.foreach(_.release())
    val db2 = Databases.sqlite(datadir, None, exclusiveLock = false)
    db1.lockFile_opt.foreach(_.release()) // releasing an old lock is a no-op
    assertThrows[AlreadyLocked](Databases.sqlite(datadir, None, exclusiveLock = false))
    assert(db2.channels.listLocalChannels() == Seq(ChannelCodecsSpec.normal))
    db2.channels.sqlite.close()
    db2.lockFile_opt.foreach(_.release())
    val db3 = Databases.sqlite(datadir, None)
    assert(db3.channels.listLocalChannels() == Seq(ChannelCodecsSpec.normal))
    db3.channels.sqlite.close()
  }

  /** How long sqlite itself waits when the database is locked, which blocks every other request on that connection. */
  private def nativeBusyTimeout(sqlite: Connection): Int = using(sqlite.createStatement()) { statement =>
    val results = statement.executeQuery("PRAGMA busy_timeout")
    results.next()
    results.getInt(1)
  }

  test("busy timeout only applies to the main database without exclusive lock") {
    val driverDefault = nativeBusyTimeout(TestDatabases.sqliteInMemory())
    val db1 = Databases.sqlite(createDatadir(), None, busyTimeout = 1234 millis)
    assert(nativeBusyTimeout(db1.channels.sqlite) == driverDefault)
    db1.channels.sqlite.close()

    // we use the configured value
    val config = ConfigFactory.parseString("sqlite { exclusive-lock = false, busy-timeout = 1234 milliseconds }")
      .withFallback(ConfigFactory.load().getConfig("eclair.db"))
    val db2 = Databases.init(config, UUID.randomUUID(), createDatadir())(null).asInstanceOf[Databases.SqliteDatabases]
    assert(nativeBusyTimeout(db2.channels.sqlite) == 0) // we don't use sqlite's busy timeout, see SqliteBusyRetry
    assert(nativeBusyTimeout(db2.network.sqlite) == driverDefault)
    assert(nativeBusyTimeout(db2.audit.sqlite) == driverDefault)
    close(db2)
  }

  // By default, we stop eclair when the timeout is reached (see FatalDbErrorSpec).
  private val throwOnBusyTimeout: SQLException => Nothing = e => throw e

  test("writes fail after the busy timeout") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 1234 millis, onBusyTimeout = throwOnBusyTimeout)
    // writes wait for other connections to release their lock, and fail after the timeout
    val other = DriverManager.getConnection(s"jdbc:sqlite:${new File(datadir, "eclair.sqlite")}")
    using(other.createStatement()) { statement =>
      statement.execute("BEGIN IMMEDIATE")
      val start = System.nanoTime()
      assertThrows[SQLException](db.channels.addOrUpdateChannel(ChannelCodecsSpec.normal))
      val elapsed = (System.nanoTime() - start).nanos
      assert(elapsed >= 1234.millis && elapsed < 3.seconds)
      statement.execute("ROLLBACK")
    }
    db.channels.addOrUpdateChannel(ChannelCodecsSpec.normal)
    other.close()
    close(db)
  }

  /** Run some code while the database is locked by another connection, which releases the lock after the given delay. */
  private def whileLocked[T](datadir: File, delay: FiniteDuration)(f: => T): T = {
    val other = openOther(datadir)
    val statement = other.createStatement()
    statement.execute("BEGIN IMMEDIATE")
    val unlock = Future(blocking {
      Thread.sleep(delay.toMillis)
      statement.execute("COMMIT")
    })
    try f finally {
      Await.result(unlock, 30 seconds)
      other.close()
    }
  }

  private def openOther(datadir: File): Connection = DriverManager.getConnection(s"jdbc:sqlite:${new File(datadir, "eclair.sqlite")}")

  private def close(db: Databases.SqliteDatabases): Unit = {
    db.channels.sqlite.close()
    db.lockFile_opt.foreach(_.release())
  }

  test("wait for other processes when writing during a concurrent read") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 2 seconds, onBusyTimeout = throwOnBusyTimeout)
    db.channels.addOrUpdateChannel(ChannelCodecsSpec.normal)
    val channelId = ChannelCodecsSpec.normal.channelId

    // another process holds the write lock while we have an ongoing read on the same connection
    val read1 = db.channels.sqlite.createStatement()
    assert(read1.executeQuery("SELECT * FROM local_channels").next())
    whileLocked(datadir, 500 millis) {
      val start = System.nanoTime()
      db.pendingCommands.addSettlementCommand(channelId, CMD_FULFILL_HTLC(1, randomBytes32(), None, None))
      assert((System.nanoTime() - start).nanos >= 300.millis)
    }
    read1.close()
    assert(db.pendingCommands.listSettlementCommands(channelId).map(_.id) == Seq(1))

    // another process writes to the database after the start of an ongoing read
    val read2 = db.channels.sqlite.createStatement()
    assert(read2.executeQuery("SELECT * FROM local_channels").next())
    val other = openOther(datadir)
    using(other.createStatement()) { statement => statement.executeUpdate("CREATE TABLE external (a INTEGER)") }
    other.close()
    val endRead = Future(blocking {
      Thread.sleep(500)
      read2.close()
    })
    db.pendingCommands.addSettlementCommand(channelId, CMD_FULFILL_HTLC(2, randomBytes32(), None, None))
    Await.result(endRead, 30 seconds)
    assert(db.pendingCommands.listSettlementCommands(channelId).map(_.id).toSet == Set(1, 2))

    // we give up once the timeout has been reached
    val read3 = db.channels.sqlite.createStatement()
    assert(read3.executeQuery("SELECT * FROM local_channels").next())
    whileLocked(datadir, 5 seconds) {
      val start = System.nanoTime()
      assertThrows[SQLException](db.pendingCommands.addSettlementCommand(channelId, CMD_FULFILL_HTLC(3, randomBytes32(), None, None)))
      val elapsed = (System.nanoTime() - start).nanos
      assert(elapsed >= 2.seconds && elapsed < 4.seconds)
    }
    read3.close()
    // other errors aren't retried
    val start = System.nanoTime()
    assertThrows[SQLException](db.channels.sqlite.createStatement().executeUpdate("INSERT INTO unknown_table VALUES (1)"))
    assert((System.nanoTime() - start).nanos < 1.second)
    close(db)
  }

  test("busy timeout isn't cumulative when there are concurrent requests") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 1 second, onBusyTimeout = throwOnBusyTimeout)
    db.channels.addOrUpdateChannel(ChannelCodecsSpec.normal)
    whileLocked(datadir, 5 seconds) {
      val start = System.nanoTime()
      val writes = (1 to 4).map(i => Future(blocking {
        assertThrows[SQLException](db.pendingCommands.addSettlementCommand(ChannelCodecsSpec.normal.channelId, CMD_FULFILL_HTLC(i, randomBytes32(), None, None)))
        (System.nanoTime() - start).nanos
      }))
      // pending writes don't block reads
      Thread.sleep(200)
      assert(db.channels.listLocalChannels() == Seq(ChannelCodecsSpec.normal))
      assert((System.nanoTime() - start).nanos < 900.millis)
      // every write fails once its own timeout has been reached, without waiting for the other writes to fail first
      writes.map(w => Await.result(w, 30 seconds)).foreach(elapsed => assert(elapsed >= 1.second && elapsed < 2.seconds))
    }
    close(db)
  }

  /** Start a slow query, which blocks every other request on that connection until it completes. */
  private def startSlowQuery(sqlite: Connection, duration: FiniteDuration): Future[Unit] = {
    val started = new CountDownLatch(1)
    SqliteFunction.create(sqlite.unwrap(classOf[SQLiteConnection]), "slow", new SqliteFunction {
      override def xFunc(): Unit = {
        started.countDown()
        Thread.sleep(duration.toMillis)
        result(1)
      }
    })
    val query = Future[Unit](blocking {
      using(sqlite.createStatement()) { statement => statement.execute("SELECT slow()") }
    })
    started.await()
    query
  }

  /**
   * Write while another process has locked the database and a slow query blocks our connection for longer than the busy
   * timeout. The other process releases its lock shortly after the end of the slow query, so the write should succeed.
   *
   * @param startWriteFirst if true, we're already waiting for the other process when the slow query starts.
   */
  private def writeDuringSlowQuery(startWriteFirst: Boolean): Unit = {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 1 second, onBusyTimeout = throwOnBusyTimeout)
    val sqlite = db.channels.sqlite
    using(sqlite.createStatement()) { statement => statement.executeUpdate("CREATE TABLE slow_test (a INTEGER NOT NULL)") }
    val other = openOther(datadir)
    val lock = other.createStatement()
    lock.execute("BEGIN IMMEDIATE")
    // we prepare the statement beforehand to ensure that the slow query blocks its execution
    using(sqlite.prepareStatement("INSERT INTO slow_test VALUES (1)")) { statement =>
      def write(): Future[Int] = Future(blocking(statement.executeUpdate()))

      val (query, result) = if (startWriteFirst) {
        val result = write()
        Thread.sleep(100)
        (startSlowQuery(sqlite, 1500 millis), result)
      } else {
        val query = startSlowQuery(sqlite, 1500 millis)
        (query, write())
      }
      Await.result(query, 30 seconds)
      Thread.sleep(200)
      lock.execute("COMMIT")
      assert(Await.result(result, 30 seconds) == 1)
    }
    other.close()
    close(db)
  }

  test("busy timeout doesn't include slow queries that delay the first attempt") {
    writeDuringSlowQuery(startWriteFirst = false)
  }

  test("busy timeout doesn't include slow queries that delay a retry") {
    writeDuringSlowQuery(startWriteFirst = true)
  }

  test("wait for other processes when using transactions") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 10 seconds)
    val sqlite = db.channels.sqlite
    using(sqlite.createStatement()) { statement => statement.executeUpdate("CREATE TABLE tx_test (a INTEGER NOT NULL)") }
    whileLocked(datadir, 500 millis) {
      val start = System.nanoTime()
      using(sqlite.createStatement(), inTransaction = true) { statement =>
        assert((System.nanoTime() - start).nanos >= 300.millis)
        statement.executeUpdate("INSERT INTO tx_test VALUES (1)")
        statement.executeUpdate("INSERT INTO tx_test VALUES (2)")
      }
    }
    // when committing, the driver releases the write lock and immediately starts another transaction: another process may
    // obtain the lock in-between
    val stop = new AtomicBoolean(false)
    val other = openOther(datadir)
    val locker = Future(blocking {
      using(other.createStatement()) { statement =>
        statement.execute("PRAGMA busy_timeout=10000")
        while (!stop.get()) {
          statement.execute("BEGIN IMMEDIATE")
          Thread.sleep(2)
          statement.execute("COMMIT")
          // sqlite doesn't queue requests for the lock: we could otherwise prevent the other connection from ever obtaining it
          Thread.sleep(1)
        }
      }
    })
    try {
      (3 to 50).foreach { i =>
        using(sqlite.createStatement(), inTransaction = true) { statement => statement.executeUpdate(s"INSERT INTO tx_test VALUES ($i)") }
      }
    } finally {
      stop.set(true)
      Await.result(locker, 30 seconds)
      other.close()
    }
    // failed transactions are rolled back
    assertThrows[SQLException](JdbcUtils.using(sqlite.createStatement(), inTransaction = true) { statement =>
      statement.executeUpdate("INSERT INTO tx_test VALUES (51)")
      statement.executeUpdate("INSERT INTO tx_test VALUES (NULL)")
    })
    assert(sqlite.getAutoCommit)
    assert(nativeBusyTimeout(sqlite) == 0)
    using(sqlite.createStatement()) { statement =>
      val results = statement.executeQuery("SELECT COUNT(*), MAX(a) FROM tx_test")
      assert(results.next())
      assert(results.getInt(1) == 50)
      assert(results.getInt(2) == 50)
    }
    close(db)
  }

  test("use the connection after failing to start a transaction") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 200 millis, onBusyTimeout = throwOnBusyTimeout)
    val sqlite = db.channels.sqlite
    using(sqlite.createStatement()) { statement => statement.executeUpdate("CREATE TABLE tx_test (a INTEGER NOT NULL)") }
    whileLocked(datadir, 1 second) {
      val error = intercept[SQLException](JdbcUtils.using(sqlite.createStatement(), inTransaction = true) { _ => fail("the transaction shouldn't start") })
      assert(error.getMessage.contains("SQLITE_BUSY"))
      // we're not in a transaction: we're back to retrying statements ourselves
      assert(sqlite.getAutoCommit)
      assert(nativeBusyTimeout(sqlite) == 0)
    }
    // the next transaction is atomic
    assertThrows[SQLException](JdbcUtils.using(sqlite.createStatement(), inTransaction = true) { statement =>
      statement.executeUpdate("INSERT INTO tx_test VALUES (1)")
      statement.executeUpdate("INSERT INTO tx_test VALUES (NULL)")
    })
    using(sqlite.createStatement()) { statement =>
      val results = statement.executeQuery("SELECT COUNT(*) FROM tx_test")
      assert(results.next())
      assert(results.getInt(1) == 0)
    }
    close(db)
  }

  test("execute batches") {
    // we execute the statements of a batch ourselves when other processes can lock the database: it must not make any difference
    val db = Databases.sqlite(createDatadir(), None, exclusiveLock = false)
    Seq(TestDatabases.sqliteInMemory(), db.channels.sqlite).foreach { sqlite =>
      def list(): Seq[(Int, String)] = using(sqlite.createStatement()) { statement => JdbcUtils.ExtendedResultSet(statement.executeQuery("SELECT * FROM batch_test ORDER BY id")).map(rs => (rs.getInt(1), rs.getString(2))).toSeq }

      using(sqlite.createStatement()) { statement => statement.executeUpdate("CREATE TABLE batch_test (id INTEGER NOT NULL PRIMARY KEY, value TEXT)") }
      using(sqlite.prepareStatement("INSERT INTO batch_test VALUES (?, ?)")) { statement =>
        statement.setInt(1, 1)
        statement.setString(2, "a")
        statement.addBatch()
        statement.setInt(1, 2) // other parameters keep their previous value
        statement.addBatch()
        statement.setInt(1, 3)
        statement.setNull(2, java.sql.Types.VARCHAR)
        statement.addBatch()
        assert(list().isEmpty) // nothing is written until we execute the batch
        assert(statement.executeBatch().toSeq == Seq(1, 1, 1))
        assert(list() == Seq((1, "a"), (2, "a"), (3, null)))
        // the batch has been cleared
        assert(statement.executeBatch().isEmpty)
        statement.setInt(1, 4)
        statement.addBatch()
        statement.clearBatch()
        assert(statement.executeBatch().isEmpty)
        // when a statement fails, we keep the previous ones and ignore the next ones
        Seq(5, 1, 6).foreach { id =>
          statement.setInt(1, id)
          statement.addBatch()
        }
        assertThrows[SQLException](statement.executeBatch())
        assert(list().map(_._1) == Seq(1, 2, 3, 5))
        assert(statement.executeBatch().isEmpty)
      }
      using(sqlite.prepareStatement("UPDATE batch_test SET value=? WHERE id=?")) { statement =>
        Seq(1, 42, 3).foreach { id =>
          statement.setString(1, "b")
          statement.setInt(2, id)
          statement.addBatch()
        }
        assert(statement.executeBatch().toSeq == Seq(1, 0, 1))
        statement.setInt(2, 5)
        statement.addBatch()
        assert(statement.executeLargeBatch().toSeq == Seq(1L))
        assert(statement.executeLargeBatch().isEmpty)
      }
    }
    // streams can only be read once: we can use them, but not in batches
    using(db.channels.sqlite.prepareStatement("INSERT INTO batch_test VALUES (7, ?)")) { statement =>
      statement.setCharacterStream(1, new StringReader("c"), 1)
      statement.addBatch()
      assertThrows[SQLFeatureNotSupportedException](statement.executeBatch())
      assert(statement.executeUpdate() == 1)
    }
    using(db.channels.sqlite.createStatement()) { statement =>
      val results = statement.executeQuery("SELECT value FROM batch_test WHERE id=7")
      assert(results.next() && results.getString(1) == "c")
    }
    close(db)
  }

  test("set database version") {
    val db = Databases.sqlite(createDatadir(), None, exclusiveLock = false)
    assert(db.channels.sqlite.isInstanceOf[SqliteBusyRetry])
    // we use different statements for sqlite and postgres: sqlite must be detected even when the connection is wrapped
    Seq(TestDatabases.sqliteInMemory(), db.channels.sqlite).foreach { sqlite =>
      using(sqlite.createStatement()) { statement =>
        assert(JdbcUtils.isSqlite(statement.getConnection))
        assert(getVersion(statement, "test1").isEmpty)
        setVersion(statement, "test1", 1)
        setVersion(statement, "test2", 5)
        assert(getVersion(statement, "test1").contains(1))
        assert(getVersion(statement, "test2").contains(5))
        // we overwrite the existing version, without changing the version of other databases
        setVersion(statement, "test1", 2)
        assert(getVersion(statement, "test1").contains(2))
        assert(getVersion(statement, "test2").contains(5))
      }
    }
    using(db.channels.sqlite.createStatement()) { statement =>
      assert(getVersion(statement, SqliteChannelsDb.DB_NAME).contains(SqliteChannelsDb.CURRENT_VERSION))
    }
    close(db)
  }

  test("set database version exclusive") {
    val db = Databases.sqlite(createDatadir(), None, exclusiveLock = true)
    assert(!db.channels.sqlite.isInstanceOf[SqliteBusyRetry])
    // we use different statements for sqlite and postgres: sqlite must be detected even when the connection is wrapped
    Seq(TestDatabases.sqliteInMemory(), db.channels.sqlite).foreach { sqlite =>
      using(sqlite.createStatement()) { statement =>
        assert(JdbcUtils.isSqlite(statement.getConnection))
        assert(getVersion(statement, "test1").isEmpty)
        setVersion(statement, "test1", 1)
        setVersion(statement, "test2", 5)
        assert(getVersion(statement, "test1").contains(1))
        assert(getVersion(statement, "test2").contains(5))
        // we overwrite the existing version, without changing the version of other databases
        setVersion(statement, "test1", 2)
        assert(getVersion(statement, "test1").contains(2))
        assert(getVersion(statement, "test2").contains(5))
      }
    }
    using(db.channels.sqlite.createStatement()) { statement =>
      assert(getVersion(statement, SqliteChannelsDb.DB_NAME).contains(SqliteChannelsDb.CURRENT_VERSION))
    }
    close(db)
  }

  test("wait for other processes when starting") {
    val datadir = createDatadir()
    close(Databases.sqlite(datadir, None, exclusiveLock = false))
    whileLocked(datadir, 1 second) {
      close(Databases.sqlite(datadir, None, exclusiveLock = false))
    }
    // if we cannot start, the error tells why
    whileLocked(datadir, 2 seconds) {
      val error = intercept[SQLException](Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 100 millis))
      assert(error.getMessage.contains("SQLITE_BUSY"))
    }
  }

  test("backup while another process writes to the database") {
    val datadir = createDatadir()
    val db = Databases.sqlite(datadir, None, exclusiveLock = false)
    db.channels.addOrUpdateChannel(ChannelCodecsSpec.normal)
    val other = openOther(datadir)
    using(other.createStatement()) { statement =>
      statement.execute("CREATE TABLE external (data BLOB)")
      (1 to 100).foreach(_ => statement.executeUpdate("INSERT INTO external VALUES (randomblob(1000000))"))
    }
    val stop = new AtomicBoolean(false)
    val writes = Future(blocking {
      using(other.createStatement()) { statement =>
        while (!stop.get()) {
          statement.executeUpdate("INSERT INTO external VALUES (1)")
          Thread.sleep(5)
        }
      }
    })
    val backupFile = new File(datadir, "eclair.sqlite.bak")
    // we overwrite incomplete backups
    Files.writeString(backupFile.toPath, "incomplete backup")
    try {
      val backup = Future(blocking(db.backup(backupFile)))
      // we can use the database during the backup
      while (!backup.isCompleted) db.channels.addOrUpdateChannel(ChannelCodecsSpec.normal)
      Await.result(backup, 30 seconds)
    } finally {
      stop.set(true)
      Await.result(writes, 30 seconds)
      other.close()
    }
    close(db)
    // the backup is valid and can be restored
    val restored = createDatadir()
    Files.copy(backupFile.toPath, new File(restored, "eclair.sqlite").toPath)
    val db1 = Databases.sqlite(restored, None)
    using(db1.channels.sqlite.createStatement()) { statement =>
      val results = statement.executeQuery("PRAGMA integrity_check")
      assert(results.next() && results.getString(1) == "ok")
    }
    assert(db1.channels.listLocalChannels() == Seq(ChannelCodecsSpec.normal))
    close(db1)
  }

  test("lock the actual database file when using symbolic links") {
    val (target, link1, link2) = (createDatadir(), createDatadir(), createDatadir())
    val file = new File(target, "eclair.sqlite").toPath
    // the links initially point to a file that doesn't exist
    Seq(link1, link2).foreach(dir => Files.createSymbolicLink(new File(dir, "eclair.sqlite").toPath, file))
    val db = Databases.sqlite(link1, None, exclusiveLock = false)
    assert(new File(target, "eclair.sqlite.lock").exists())
    Seq(target, link1, link2).foreach(dir => {
      val error = intercept[AlreadyLocked](Databases.sqlite(dir, None, exclusiveLock = false))
      assert(error.getMessage.contains("Do NOT delete this file"))
    })
    close(db)
    close(Databases.sqlite(link2, None, exclusiveLock = false))
  }

  test("release lock file if databases cannot be opened") {
    val datadir = createDatadir()
    val jdbcUrlPath = new File(datadir, "last_jdbcurl")
    Files.writeString(jdbcUrlPath.toPath, "postgres")
    assertThrows[JdbcUrlChanged](Databases.sqlite(datadir, Some(jdbcUrlPath), exclusiveLock = false))
    SqliteLockFile.acquire(new File(datadir, "eclair.sqlite.lock")).release()
  }

  test("lock file is enforced across processes") {
    val file = new File(createDatadir(), "eclair.sqlite.lock")

    def tryLockInOtherProcess(): Int = {
      val java = new File(System.getProperty("java.home"), "bin/java").getPath
      val source = new File(file.getParentFile, "TryLock.java")
      Files.writeString(source.toPath,
        """import java.nio.channels.FileChannel;
          |import java.nio.file.*;
          |public class TryLock {
          |  public static void main(String[] args) throws Exception {
          |    try (FileChannel c = FileChannel.open(Path.of(args[0]), StandardOpenOption.WRITE)) {
          |      System.exit(c.tryLock() == null ? 10 : 20);
          |    }
          |  }
          |}""".stripMargin)
      Process(Seq(java, source.getPath, file.getPath)).!
    }

    val lock = SqliteLockFile.acquire(file)
    assertThrows[AlreadyLocked](SqliteLockFile.acquire(file))
    assert(tryLockInOtherProcess() == 10)
    lock.release()
    assert(tryLockInOtherProcess() == 20)
  }

}
