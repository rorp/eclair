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

package fr.acinq.eclair.db.jdbc

import fr.acinq.bitcoin.scalacompat.ByteVector32
import fr.acinq.eclair.{MilliSatoshi, Paginated}
import grizzled.slf4j.Logger
import org.sqlite.SQLiteConnection
import scodec.Decoder
import scodec.bits.{BitVector, ByteVector}

import java.io.{InputStream, Reader}
import java.math.BigDecimal
import java.net.URL
import java.sql.{Blob, CallableStatement, Clob, Connection, DatabaseMetaData, Date, NClob, ParameterMetaData, PreparedStatement, Ref, ResultSet, ResultSetMetaData, RowId, SQLType, SQLWarning, SQLXML, Savepoint, ShardingKey, Statement, Struct, Time, Timestamp, Array => SqlArray}
import java.util.concurrent.Executor
import java.util.{Calendar, Properties, UUID, Map => JMap}
import javax.sql.DataSource

trait JdbcUtils {

  import ExtendedResultSet._

  def withConnection[T](f: Connection => T)(implicit dataSource: DataSource): T = {
    val connection = dataSource.getConnection()
    try {
      f(connection)
    } finally {
      connection.close()
    }
  }

  /**
   * This helper makes sure statements are correctly closed.
   *
   * @param inTransaction if set to true, all updates in the block will be run in a transaction.
   */
  def using[T <: Statement, U](statement: T, inTransaction: Boolean = false)(block: T => U): U = {
    val autoCommit = statement.getConnection.getAutoCommit
    try {
      if (inTransaction) statement.getConnection.setAutoCommit(false)
      val res = block(statement)
      if (inTransaction) statement.getConnection.commit()
      res
    } catch {
      case t: Exception =>
        if (inTransaction) statement.getConnection.rollback()
        throw t
    } finally {
      if (inTransaction) statement.getConnection.setAutoCommit(autoCommit)
      if (statement != null) statement.close()
    }
  }

  private def createVersionTable(statement: Statement): Unit = {
    statement.executeUpdate("CREATE TABLE IF NOT EXISTS versions (db_name TEXT NOT NULL PRIMARY KEY, version INTEGER NOT NULL)")
  }

  /**
   * Several logical databases (channels, network, peers) may be stored in the same physical database.
   * We keep track of their respective version using a dedicated table. The version entry will be created if
   * there is none but will never be updated here (use setVersion to do that).
   */
  def getVersion(statement: Statement, db_name: String): Option[Int] = {
    createVersionTable(statement)
    // if there was a previous version installed, this will return a different value from current version
    statement.executeQuery(s"SELECT version FROM versions WHERE db_name='$db_name'")
      .map(rs => rs.getInt("version"))
      .headOption
  }

  /**
   * We made some changes in the v0.13.0 and v0.13.1 releases to allow deprecating legacy channel data and channel types.
   * It is thus not possible to directly upgrade from an eclair version earlier than v0.13.x without going through some
   * data migration code.
   *
   * In the v0.13.0 release, we:
   *   - introduced channel codecs v5
   *   - migrated all channels to this codec version
   *   - incremented the channels DB version to 7 (sqlite) and 11 (postgres)
   *
   * In the v0.13.1 release, we:
   *   - refused to start if the channels DB version wasn't 7 (sqlite) or 11 (postgres), to force node operators to
   *     run the v0.13.0 release first to migrate their channels to channel codecs v5
   *   - removed support for older channel codecs
   *   - moved closed channels to a dedicated DB table, that doesn't have a dependency on legacy channel types, to
   *     allow deprecating channel types that aren't used anymore
   *   - incremented the channels DB version to 8 (sqlite) and 12 (postgres)
   *
   * We warn node operators that they must first run the v0.13.x releases to migrate their channel data and prevent
   * eclair from starting.
   */
  def checkChannelsDbVersion(statement: Statement, db_name: String, isSqlite: Boolean): Unit = {
    val eclair130 = if (isSqlite) 7 else 11
    val eclair131 = if (isSqlite) 8 else 12
    getVersion(statement, db_name) match {
      case Some(v) if v < eclair130 => throw new IllegalArgumentException("You are updating from a version of eclair older than v0.13.0: please update to the v0.13.0 release first to migrate your channel data, then to the v0.13.1 release to migrate your closed channels, and afterwards you'll be able to update to the latest version.")
      case Some(v) if v < eclair131 => throw new IllegalArgumentException("You are updating from a version of eclair older than v0.13.1: please update to the v0.13.1 release first to migrate your closed channels, and afterwards you'll be able to update to the latest version.")
      case _ => ()
    }
  }

  /**
   * Updates the version for a particular logical database, it will overwrite the previous version.
   *
   * NB: we could define this method in [[fr.acinq.eclair.db.sqlite.SqliteUtils]] and [[fr.acinq.eclair.db.pg.PgUtils]]
   * but it would make testing more complicated because we need to use one or the other depending on the backend.
   */
  def setVersion(statement: Statement, db_name: String, newVersion: Int): Unit = {
    createVersionTable(statement)
    if (isSqlite(statement.getConnection)) {
      // if there was no version for the current db, then insert the current version
      statement.executeUpdate(s"INSERT OR IGNORE INTO versions VALUES ('$db_name', $newVersion)")
      // if there was an existing version, then previous step was a no-op, now we overwrite the existing version
      statement.executeUpdate(s"UPDATE versions SET version=$newVersion WHERE db_name='$db_name'")
    } else { // if it isn't an sqlite connection, we assume it's postgres
      // insert or update the version
      statement.executeUpdate(s"INSERT INTO versions VALUES ('$db_name', $newVersion) ON CONFLICT (db_name) DO UPDATE SET version = EXCLUDED.version ;")
    }
  }

  /**
   * A utility method that efficiently migrate a table using a provided migration method
   */
  def migrateTable(source: Connection,
                   destination: Connection,
                   sourceTable: String,
                   migrateSql: String,
                   migrate: (ResultSet, PreparedStatement) => Unit)(implicit logger: Logger): Int = {
    val insertStatement = destination.prepareStatement(migrateSql)
    val batchSize = 50
    using(source.prepareStatement(s"SELECT * FROM $sourceTable")) { queryStatement =>
      val rs = queryStatement.executeQuery()
      var inserted = 0
      var batchCount = 0
      while (rs.next()) {
        migrate(rs, insertStatement)
        insertStatement.addBatch()
        batchCount = batchCount + 1
        if (batchCount % batchSize == 0) {
          inserted = inserted + insertStatement.executeBatch().sum
          batchCount = 0
        }
      }
      inserted = inserted + insertStatement.executeBatch().sum
      logger.info(s"migrated $inserted rows from table $sourceTable")
      inserted
    }
  }

  def isSqlite(connection: Connection): Boolean = connection.isWrapperFor(classOf[SQLiteConnection]) // the connection may be wrapped (see SqliteBusyRetry)

  case class ExtendedResultSet(rs: ResultSet) extends Iterable[ResultSet] {

    /**
     * Iterates over all rows of a result set.
     *
     * Careful: the iterator is lazy, it must be materialized before the [[ResultSet]] is closed, by converting the end
     * result in a collection or an option.
     */
    override def iterator: Iterator[ResultSet] = {
      // @formatter:off
      new Iterator[ResultSet] {
        def hasNext: Boolean = rs.next()
        def next(): ResultSet = rs
      }
      // @formatter:on
    }

    /** This helper assumes that there is a "data" column available, that can be decoded with the provided codec */
    def mapCodec[T](codec: Decoder[T]): Iterable[T] = rs.map(rs => codec.decode(BitVector(rs.getBytes("data"))).require.value)

    def getByteVectorFromHex(columnLabel: String): ByteVector = {
      val s = rs.getString(columnLabel).stripPrefix("\\x")
      ByteVector.fromValidHex(s)
    }

    def getByteVectorFromHexNullable(columnLabel: String): Option[ByteVector] = {
      val s = rs.getString(columnLabel)
      if (rs.wasNull()) None else Some(ByteVector.fromValidHex(s))
    }

    def getByteVector32FromHex(columnLabel: String): ByteVector32 = {
      val s = rs.getString(columnLabel)
      ByteVector32(ByteVector.fromValidHex(s))
    }

    def getByteVector32FromHexNullable(columnLabel: String): Option[ByteVector32] = {
      val s = rs.getString(columnLabel)
      if (rs.wasNull()) None else Some(ByteVector32(ByteVector.fromValidHex(s)))
    }

    def getBitVectorOpt(columnLabel: String): Option[BitVector] = Option(rs.getBytes(columnLabel)).map(BitVector(_))

    def getByteVector(columnLabel: String): ByteVector = ByteVector(rs.getBytes(columnLabel))

    def getByteVectorNullable(columnLabel: String): Option[ByteVector] = {
      val result = rs.getBytes(columnLabel)
      if (rs.wasNull()) None else Some(ByteVector(result))
    }

    def getByteVector32(columnLabel: String): ByteVector32 = ByteVector32(ByteVector(rs.getBytes(columnLabel)))

    def getByteVector32Nullable(columnLabel: String): Option[ByteVector32] = {
      val bytes = rs.getBytes(columnLabel)
      if (rs.wasNull()) None else Some(ByteVector32(ByteVector(bytes)))
    }

    def getStringNullable(columnLabel: String): Option[String] = {
      val result = rs.getString(columnLabel)
      if (rs.wasNull()) None else Some(result)
    }

    def getLongNullable(columnLabel: String): Option[Long] = {
      val result = rs.getLong(columnLabel)
      if (rs.wasNull()) None else Some(result)
    }

    def getMilliSatoshiNullable(label: String): Option[MilliSatoshi] = {
      val result = rs.getLong(label)
      if (rs.wasNull()) None else Some(MilliSatoshi(result))
    }

    def getTimestampNullable(label: String): Option[Timestamp] = {
      val result = rs.getTimestamp(label)
      if (rs.wasNull()) None else Some(result)
    }
  }

  object ExtendedResultSet {
    implicit def conv(rs: ResultSet): ExtendedResultSet = ExtendedResultSet(rs)
  }

  def limited(sql: String, paginated_opt: Option[Paginated]): String = paginated_opt match {
    case Some(paginated) => s"$sql LIMIT ${paginated.count} OFFSET ${paginated.skip}"
    case None => sql
  }

}

object JdbcUtils extends JdbcUtils

class ConnectionWrapper(connection: Connection) extends Connection {
  // @formatter:off
  override def createStatement(): Statement = connection.createStatement()
  override def createStatement(resultSetType: Int, resultSetConcurrency: Int): Statement = connection.createStatement(resultSetType, resultSetConcurrency)
  override def createStatement(resultSetType: Int, resultSetConcurrency: Int, resultSetHoldability: Int): Statement = connection.createStatement(resultSetType, resultSetConcurrency, resultSetHoldability)
  override def prepareStatement(sql: String): PreparedStatement = connection.prepareStatement(sql)
  override def prepareStatement(sql: String, resultSetType: Int, resultSetConcurrency: Int): PreparedStatement = connection.prepareStatement(sql, resultSetType, resultSetConcurrency)
  override def prepareStatement(sql: String, resultSetType: Int, resultSetConcurrency: Int, resultSetHoldability: Int): PreparedStatement = connection.prepareStatement(sql, resultSetType, resultSetConcurrency, resultSetHoldability)
  override def prepareStatement(sql: String, autoGeneratedKeys: Int): PreparedStatement = connection.prepareStatement(sql, autoGeneratedKeys)
  override def prepareStatement(sql: String, columnIndexes: Array[Int]): PreparedStatement = connection.prepareStatement(sql, columnIndexes)
  override def prepareStatement(sql: String, columnNames: Array[String]): PreparedStatement = connection.prepareStatement(sql, columnNames)
  override def prepareCall(sql: String): CallableStatement = connection.prepareCall(sql)
  override def prepareCall(sql: String, resultSetType: Int, resultSetConcurrency: Int): CallableStatement = connection.prepareCall(sql, resultSetType, resultSetConcurrency)
  override def prepareCall(sql: String, resultSetType: Int, resultSetConcurrency: Int, resultSetHoldability: Int): CallableStatement = connection.prepareCall(sql, resultSetType, resultSetConcurrency, resultSetHoldability)
  override def nativeSQL(sql: String): String = connection.nativeSQL(sql)
  override def setAutoCommit(autoCommit: Boolean): Unit = connection.setAutoCommit(autoCommit)
  override def getAutoCommit: Boolean = connection.getAutoCommit
  override def commit(): Unit = connection.commit()
  override def rollback(): Unit = connection.rollback()
  override def rollback(savepoint: Savepoint): Unit = connection.rollback(savepoint)
  override def setSavepoint(): Savepoint = connection.setSavepoint()
  override def setSavepoint(name: String): Savepoint = connection.setSavepoint(name)
  override def releaseSavepoint(savepoint: Savepoint): Unit = connection.releaseSavepoint(savepoint)
  override def close(): Unit = connection.close()
  override def isClosed: Boolean = connection.isClosed
  override def abort(executor: Executor): Unit = connection.abort(executor)
  override def isValid(timeout: Int): Boolean = connection.isValid(timeout)
  override def getMetaData: DatabaseMetaData = connection.getMetaData
  override def setReadOnly(readOnly: Boolean): Unit = connection.setReadOnly(readOnly)
  override def isReadOnly: Boolean = connection.isReadOnly
  override def setCatalog(catalog: String): Unit = connection.setCatalog(catalog)
  override def getCatalog: String = connection.getCatalog
  override def setSchema(schema: String): Unit = connection.setSchema(schema)
  override def getSchema: String = connection.getSchema
  override def setTransactionIsolation(level: Int): Unit = connection.setTransactionIsolation(level)
  override def getTransactionIsolation: Int = connection.getTransactionIsolation
  override def getWarnings: SQLWarning = connection.getWarnings
  override def clearWarnings(): Unit = connection.clearWarnings()
  override def getTypeMap: JMap[String, Class[_]] = connection.getTypeMap
  override def setTypeMap(map: JMap[String, Class[_]]): Unit = connection.setTypeMap(map)
  override def setHoldability(holdability: Int): Unit = connection.setHoldability(holdability)
  override def getHoldability: Int = connection.getHoldability
  override def createClob(): Clob = connection.createClob()
  override def createBlob(): Blob = connection.createBlob()
  override def createNClob(): NClob = connection.createNClob()
  override def createSQLXML(): SQLXML = connection.createSQLXML()
  override def createArrayOf(typeName: String, elements: Array[AnyRef]): SqlArray = connection.createArrayOf(typeName, elements)
  override def createStruct(typeName: String, attributes: Array[AnyRef]): Struct = connection.createStruct(typeName, attributes)
  override def setClientInfo(name: String, value: String): Unit = connection.setClientInfo(name, value)
  override def setClientInfo(properties: Properties): Unit = connection.setClientInfo(properties)
  override def getClientInfo(name: String): String = connection.getClientInfo(name)
  override def getClientInfo: Properties = connection.getClientInfo
  override def setNetworkTimeout(executor: Executor, milliseconds: Int): Unit = connection.setNetworkTimeout(executor, milliseconds)
  override def getNetworkTimeout: Int = connection.getNetworkTimeout
  override def beginRequest(): Unit = connection.beginRequest()
  override def endRequest(): Unit = connection.endRequest()
  override def setShardingKeyIfValid(shardingKey: ShardingKey, superShardingKey: ShardingKey, timeout: Int): Boolean = connection.setShardingKeyIfValid(shardingKey, superShardingKey, timeout)
  override def setShardingKeyIfValid(shardingKey: ShardingKey, timeout: Int): Boolean = connection.setShardingKeyIfValid(shardingKey, timeout)
  override def setShardingKey(shardingKey: ShardingKey, superShardingKey: ShardingKey): Unit = connection.setShardingKey(shardingKey, superShardingKey)
  override def setShardingKey(shardingKey: ShardingKey): Unit = connection.setShardingKey(shardingKey)
  override def unwrap[T](iface: Class[T]): T = connection.unwrap(iface)
  override def isWrapperFor(iface: Class[_]): Boolean = connection.isWrapperFor(iface)
  override def toString: String = connection.toString
  // @formatter:on
}

class StatementWrapper(statement: Statement) extends Statement {
  // @formatter:off
  override def execute(sql: String): Boolean = statement.execute(sql)
  override def execute(sql: String, autoGeneratedKeys: Int): Boolean = statement.execute(sql, autoGeneratedKeys)
  override def execute(sql: String, columnIndexes: Array[Int]): Boolean = statement.execute(sql, columnIndexes)
  override def execute(sql: String, columnNames: Array[String]): Boolean = statement.execute(sql, columnNames)
  override def executeQuery(sql: String): ResultSet = statement.executeQuery(sql)
  override def executeUpdate(sql: String): Int = statement.executeUpdate(sql)
  override def executeUpdate(sql: String, autoGeneratedKeys: Int): Int = statement.executeUpdate(sql, autoGeneratedKeys)
  override def executeUpdate(sql: String, columnIndexes: Array[Int]): Int = statement.executeUpdate(sql, columnIndexes)
  override def executeUpdate(sql: String, columnNames: Array[String]): Int = statement.executeUpdate(sql, columnNames)
  override def executeLargeUpdate(sql: String): Long = statement.executeLargeUpdate(sql)
  override def executeLargeUpdate(sql: String, autoGeneratedKeys: Int): Long = statement.executeLargeUpdate(sql, autoGeneratedKeys)
  override def executeLargeUpdate(sql: String, columnIndexes: Array[Int]): Long = statement.executeLargeUpdate(sql, columnIndexes)
  override def executeLargeUpdate(sql: String, columnNames: Array[String]): Long = statement.executeLargeUpdate(sql, columnNames)
  override def addBatch(sql: String): Unit = statement.addBatch(sql)
  override def clearBatch(): Unit = statement.clearBatch()
  override def executeBatch(): Array[Int] = statement.executeBatch()
  override def executeLargeBatch(): Array[Long] = statement.executeLargeBatch()
  override def getConnection: Connection = statement.getConnection
  override def close(): Unit = statement.close()
  override def isClosed: Boolean = statement.isClosed
  override def closeOnCompletion(): Unit = statement.closeOnCompletion()
  override def isCloseOnCompletion: Boolean = statement.isCloseOnCompletion
  override def cancel(): Unit = statement.cancel()
  override def getResultSet: ResultSet = statement.getResultSet
  override def getUpdateCount: Int = statement.getUpdateCount
  override def getLargeUpdateCount: Long = statement.getLargeUpdateCount
  override def getMoreResults: Boolean = statement.getMoreResults
  override def getMoreResults(current: Int): Boolean = statement.getMoreResults(current)
  override def getGeneratedKeys: ResultSet = statement.getGeneratedKeys
  override def setMaxFieldSize(max: Int): Unit = statement.setMaxFieldSize(max)
  override def getMaxFieldSize: Int = statement.getMaxFieldSize
  override def setMaxRows(max: Int): Unit = statement.setMaxRows(max)
  override def getMaxRows: Int = statement.getMaxRows
  override def setLargeMaxRows(max: Long): Unit = statement.setLargeMaxRows(max)
  override def getLargeMaxRows: Long = statement.getLargeMaxRows
  override def setEscapeProcessing(enable: Boolean): Unit = statement.setEscapeProcessing(enable)
  override def setQueryTimeout(seconds: Int): Unit = statement.setQueryTimeout(seconds)
  override def getQueryTimeout: Int = statement.getQueryTimeout
  override def getWarnings: SQLWarning = statement.getWarnings
  override def clearWarnings(): Unit = statement.clearWarnings()
  override def setCursorName(name: String): Unit = statement.setCursorName(name)
  override def setFetchDirection(direction: Int): Unit = statement.setFetchDirection(direction)
  override def getFetchDirection: Int = statement.getFetchDirection
  override def setFetchSize(rows: Int): Unit = statement.setFetchSize(rows)
  override def getFetchSize: Int = statement.getFetchSize
  override def getResultSetConcurrency: Int = statement.getResultSetConcurrency
  override def getResultSetType: Int = statement.getResultSetType
  override def getResultSetHoldability: Int = statement.getResultSetHoldability
  override def setPoolable(poolable: Boolean): Unit = statement.setPoolable(poolable)
  override def isPoolable: Boolean = statement.isPoolable
  override def enquoteLiteral(value: String): String = statement.enquoteLiteral(value)
  override def enquoteIdentifier(identifier: String, alwaysQuote: Boolean): String = statement.enquoteIdentifier(identifier, alwaysQuote)
  override def isSimpleIdentifier(identifier: String): Boolean = statement.isSimpleIdentifier(identifier)
  override def enquoteNCharLiteral(value: String): String = statement.enquoteNCharLiteral(value)
  override def unwrap[T](iface: Class[T]): T = statement.unwrap(iface)
  override def isWrapperFor(iface: Class[_]): Boolean = statement.isWrapperFor(iface)
  override def toString: String = statement.toString
  // @formatter:on
}

class PreparedStatementWrapper(statement: PreparedStatement) extends StatementWrapper(statement) with PreparedStatement {

  /**
   * Every parameter is set by calling this function, except those that are read from a stream.
   *
   * @param set sets the parameter on the underlying statement: it can be called several times.
   */
  protected def setParameter(index: Int)(set: => Unit): Unit = set

  /**
   * Every parameter that is read from a stream is set by calling this function.
   *
   * @param set sets the parameter on the underlying statement: it must be called only once, because it consumes the stream.
   */
  protected def setStreamParameter(index: Int)(set: => Unit): Unit = set

  // @formatter:off
  override def execute(): Boolean = statement.execute()
  override def executeQuery(): ResultSet = statement.executeQuery()
  override def executeUpdate(): Int = statement.executeUpdate()
  override def executeLargeUpdate(): Long = statement.executeLargeUpdate()
  override def addBatch(): Unit = statement.addBatch()
  override def clearParameters(): Unit = statement.clearParameters()
  override def getMetaData: ResultSetMetaData = statement.getMetaData
  override def getParameterMetaData: ParameterMetaData = statement.getParameterMetaData
  override def setNull(i: Int, sqlType: Int): Unit = setParameter(i)(statement.setNull(i, sqlType))
  override def setNull(i: Int, sqlType: Int, typeName: String): Unit = setParameter(i)(statement.setNull(i, sqlType, typeName))
  override def setBoolean(i: Int, x: Boolean): Unit = setParameter(i)(statement.setBoolean(i, x))
  override def setByte(i: Int, x: Byte): Unit = setParameter(i)(statement.setByte(i, x))
  override def setShort(i: Int, x: Short): Unit = setParameter(i)(statement.setShort(i, x))
  override def setInt(i: Int, x: Int): Unit = setParameter(i)(statement.setInt(i, x))
  override def setLong(i: Int, x: Long): Unit = setParameter(i)(statement.setLong(i, x))
  override def setFloat(i: Int, x: Float): Unit = setParameter(i)(statement.setFloat(i, x))
  override def setDouble(i: Int, x: Double): Unit = setParameter(i)(statement.setDouble(i, x))
  override def setBigDecimal(i: Int, x: BigDecimal): Unit = setParameter(i)(statement.setBigDecimal(i, x))
  override def setString(i: Int, x: String): Unit = setParameter(i)(statement.setString(i, x))
  override def setNString(i: Int, x: String): Unit = setParameter(i)(statement.setNString(i, x))
  override def setBytes(i: Int, x: Array[Byte]): Unit = setParameter(i)(statement.setBytes(i, x))
  override def setDate(i: Int, x: Date): Unit = setParameter(i)(statement.setDate(i, x))
  override def setDate(i: Int, x: Date, calendar: Calendar): Unit = setParameter(i)(statement.setDate(i, x, calendar))
  override def setTime(i: Int, x: Time): Unit = setParameter(i)(statement.setTime(i, x))
  override def setTime(i: Int, x: Time, calendar: Calendar): Unit = setParameter(i)(statement.setTime(i, x, calendar))
  override def setTimestamp(i: Int, x: Timestamp): Unit = setParameter(i)(statement.setTimestamp(i, x))
  override def setTimestamp(i: Int, x: Timestamp, calendar: Calendar): Unit = setParameter(i)(statement.setTimestamp(i, x, calendar))
  override def setObject(i: Int, x: AnyRef): Unit = setParameter(i)(statement.setObject(i, x))
  override def setObject(i: Int, x: AnyRef, targetSqlType: Int): Unit = setParameter(i)(statement.setObject(i, x, targetSqlType))
  override def setObject(i: Int, x: AnyRef, targetSqlType: Int, scaleOrLength: Int): Unit = setParameter(i)(statement.setObject(i, x, targetSqlType, scaleOrLength))
  override def setObject(i: Int, x: AnyRef, targetSqlType: SQLType): Unit = setParameter(i)(statement.setObject(i, x, targetSqlType))
  override def setObject(i: Int, x: AnyRef, targetSqlType: SQLType, scaleOrLength: Int): Unit = setParameter(i)(statement.setObject(i, x, targetSqlType, scaleOrLength))
  override def setRef(i: Int, x: Ref): Unit = setParameter(i)(statement.setRef(i, x))
  override def setRowId(i: Int, x: RowId): Unit = setParameter(i)(statement.setRowId(i, x))
  override def setURL(i: Int, x: URL): Unit = setParameter(i)(statement.setURL(i, x))
  override def setArray(i: Int, x: SqlArray): Unit = setParameter(i)(statement.setArray(i, x))
  override def setSQLXML(i: Int, x: SQLXML): Unit = setParameter(i)(statement.setSQLXML(i, x))
  override def setBlob(i: Int, x: Blob): Unit = setParameter(i)(statement.setBlob(i, x))
  override def setClob(i: Int, x: Clob): Unit = setParameter(i)(statement.setClob(i, x))
  override def setNClob(i: Int, x: NClob): Unit = setParameter(i)(statement.setNClob(i, x))
  override def setBlob(i: Int, x: InputStream): Unit = setStreamParameter(i)(statement.setBlob(i, x))
  override def setBlob(i: Int, x: InputStream, length: Long): Unit = setStreamParameter(i)(statement.setBlob(i, x, length))
  override def setClob(i: Int, x: Reader): Unit = setStreamParameter(i)(statement.setClob(i, x))
  override def setClob(i: Int, x: Reader, length: Long): Unit = setStreamParameter(i)(statement.setClob(i, x, length))
  override def setNClob(i: Int, x: Reader): Unit = setStreamParameter(i)(statement.setNClob(i, x))
  override def setNClob(i: Int, x: Reader, length: Long): Unit = setStreamParameter(i)(statement.setNClob(i, x, length))
  override def setAsciiStream(i: Int, x: InputStream): Unit = setStreamParameter(i)(statement.setAsciiStream(i, x))
  override def setAsciiStream(i: Int, x: InputStream, length: Int): Unit = setStreamParameter(i)(statement.setAsciiStream(i, x, length))
  override def setAsciiStream(i: Int, x: InputStream, length: Long): Unit = setStreamParameter(i)(statement.setAsciiStream(i, x, length))
  @deprecated("use setCharacterStream instead", "jdbc 2.0")
  override def setUnicodeStream(i: Int, x: InputStream, length: Int): Unit = setStreamParameter(i)(statement.setUnicodeStream(i, x, length))
  override def setBinaryStream(i: Int, x: InputStream): Unit = setStreamParameter(i)(statement.setBinaryStream(i, x))
  override def setBinaryStream(i: Int, x: InputStream, length: Int): Unit = setStreamParameter(i)(statement.setBinaryStream(i, x, length))
  override def setBinaryStream(i: Int, x: InputStream, length: Long): Unit = setStreamParameter(i)(statement.setBinaryStream(i, x, length))
  override def setCharacterStream(i: Int, x: Reader): Unit = setStreamParameter(i)(statement.setCharacterStream(i, x))
  override def setCharacterStream(i: Int, x: Reader, length: Int): Unit = setStreamParameter(i)(statement.setCharacterStream(i, x, length))
  override def setCharacterStream(i: Int, x: Reader, length: Long): Unit = setStreamParameter(i)(statement.setCharacterStream(i, x, length))
  override def setNCharacterStream(i: Int, x: Reader): Unit = setStreamParameter(i)(statement.setNCharacterStream(i, x))
  override def setNCharacterStream(i: Int, x: Reader, length: Long): Unit = setStreamParameter(i)(statement.setNCharacterStream(i, x, length))
  // @formatter:on
}
