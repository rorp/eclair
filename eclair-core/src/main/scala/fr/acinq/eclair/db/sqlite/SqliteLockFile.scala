/*
 * Copyright 2026 ACINQ SAS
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

import java.io.File
import java.nio.channels.FileChannel
import java.nio.file.{Path, StandardOpenOption}

/**
 * An exclusive lock on a dedicated file, which prevents several eclair instances from using the same sqlite databases
 * when we don't lock the database file itself (see [[SqliteUtils.obtainExclusiveLock]]).
 *
 * The lock is owned by the process: the operating system releases it when the process terminates, even after a crash.
 * The lock file itself must never be deleted: its existence doesn't mean that the lock is held, but deleting it while
 * the lock is held lets another instance create and lock a new file.
 */
class SqliteLockFile private(path: Path, channel: FileChannel) {
  def release(): Unit = SqliteLockFile.release(path, channel)
}

object SqliteLockFile {

  case class AlreadyLocked(file: File) extends RuntimeException(s"could not lock $file: the database is already used by another running eclair instance, which must be stopped first. Do NOT delete this file: it is never stale (the lock is automatically released when eclair stops), and running two instances with the same database leads to loss of funds.")

  /**
   * Locks held by the current process. File locks don't protect against concurrent access from the same process, and
   * on some systems closing any channel to a file releases all of the locks that the process holds on that file: we must
   * thus check this before opening the file. This also ensures that channels aren't garbage-collected, which would
   * release the lock.
   */
  private val locked = collection.mutable.Map.empty[Path, FileChannel]

  /**
   * Obtain the lock protecting the given database file, or throw if it is already held. The lock file is next to the
   * actual database file, after resolving symbolic links: the same database always uses the same lock.
   */
  def acquireFor(database: File): SqliteLockFile = {
    // We cannot resolve links to a file that doesn't exist yet. Note that we must not open the database file if it
    // exists: on some systems, closing it would release the locks that sqlite may hold on it in this process.
    if (!database.exists()) FileChannel.open(database.toPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE).close()
    val resolved = database.toPath.toRealPath()
    acquire(resolved.resolveSibling(s"${resolved.getFileName}.lock").toFile)
  }

  /** Obtain the lock, or throw if it is already held by this process or another one. */
  def acquire(file: File): SqliteLockFile = synchronized {
    val path = file.getCanonicalFile.toPath
    if (locked.contains(path)) throw AlreadyLocked(file)
    val channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE)
    try {
      if (channel.tryLock() == null) throw AlreadyLocked(file)
    } catch {
      case t: Throwable =>
        channel.close()
        throw t
    }
    locked += path -> channel
    new SqliteLockFile(path, channel)
  }

  private def release(path: Path, channel: FileChannel): Unit = synchronized {
    // Closing the channel releases the lock. We ignore locks that have already been released.
    if (locked.get(path).contains(channel)) {
      locked -= path
      channel.close()
    }
  }

}
