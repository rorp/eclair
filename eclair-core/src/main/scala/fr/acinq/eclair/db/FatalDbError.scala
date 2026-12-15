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

package fr.acinq.eclair.db

import fr.acinq.eclair.NotificationsLogger
import grizzled.slf4j.Logging

import java.sql.SQLException
import java.util.concurrent.atomic.AtomicReference

/**
 * Most actors don't expect database errors: they are resumed by their supervisor after losing the message they were
 * processing. This is fine when errors are exceptional, but not when other processes are allowed to lock our database: we
 * stop eclair in that case (see [[fr.acinq.eclair.db.sqlite.SqliteBusyRetry]]).
 */
object FatalDbError extends Logging {

  /** A write that hasn't completed yet. We use a class to compare instances by reference. */
  private class PendingWrite(val description: () => String)

  /** We start in the [[State.Running]] state, and can only move to the [[State.Stopping]] state, which is final. */
  private sealed trait State

  private object State {
    /** We remember the writes that haven't completed yet: we will log them if we stop. */
    case class Running(pendingWrites: Set[PendingWrite]) extends State

    /**
     * Pending writes have been logged. Actors keep running until the JVM exits, but their writes are unlikely to complete:
     * we log them when they start.
     */
    case object Stopping extends State
  }

  private val state = new AtomicReference[State](State.Running(Set.empty))

  /**
   * Remember what we are trying to write until we're done, to be able to log it if we [[stop]] in the meantime. This must be
   * used for writes that we cannot afford to miss. Note that we never stop from here: errors are simply propagated.
   *
   * @param description what we are trying to write: it must contain everything that is needed to manually recover the
   *                    missing data.
   */
  def logIfStopped[T](description: => String)(write: => T): T = {
    val pending = new PendingWrite(() => description)
    writeStarted(pending)
    try write finally writeCompleted(pending)
  }

  private def writeStarted(write: PendingWrite): Unit = {
    val previous = state.getAndUpdate {
      case State.Running(pendingWrites) => State.Running(pendingWrites + write)
      case State.Stopping => State.Stopping
    }
    previous match {
      case _: State.Running => ()
      case State.Stopping => logIncomplete(write)
    }
  }

  private def writeCompleted(write: PendingWrite): Unit = state.updateAndGet {
    case State.Running(pendingWrites) => State.Running(pendingWrites - write)
    case State.Stopping => State.Stopping
  }

  /** Stop eclair because the database is unavailable. */
  def stop(t: SQLException): Nothing = {
    // Several actors usually fail to write at the same time: the first one that fails stops eclair, potentially before the
    // others had a chance to fail, so we log all of the pending writes.
    state.getAndSet(State.Stopping) match {
      case State.Running(pendingWrites) => pendingWrites.foreach(logIncomplete)
      case State.Stopping => () // another actor has already logged them
    }
    logger.error("eclair is shutting down because of a fatal database error: ", t)
    NotificationsLogger.logFatalError("eclair is shutting down because of a fatal database error", t)
    sys.exit(1)
  }

  private def logIncomplete(write: PendingWrite): Unit = logger.error(s"eclair stopped while writing ${write.description()}: it may not have been stored")

}
