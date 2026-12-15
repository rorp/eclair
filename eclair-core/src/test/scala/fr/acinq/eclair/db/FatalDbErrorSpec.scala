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

import akka.actor.typed.scaladsl.adapter.ClassicActorRefOps
import akka.actor.{ActorContext, ActorRef, ActorSystem, SupervisorStrategy}
import akka.testkit.{TestFSMRef, TestKit, TestProbe}
import com.softwaremill.quicklens.ModifyPimp
import com.typesafe.config.ConfigFactory
import fr.acinq.bitcoin.scalacompat.Crypto.PublicKey
import fr.acinq.bitcoin.scalacompat.{ByteVector32, Crypto, OutPoint, SatoshiLong, Transaction, TxId, TxIn, TxOut}
import fr.acinq.eclair.TestDatabases.forAllDbs
import fr.acinq.eclair.blockchain.DummyOnChainWallet
import fr.acinq.eclair.blockchain.bitcoind.ZmqWatcher.WatchFundingSpentTriggered
import fr.acinq.eclair.channel._
import fr.acinq.eclair.channel.states.ChannelStateTestsBase
import fr.acinq.eclair.channel.states.ChannelStateTestsBase.PimpTestFSM
import fr.acinq.eclair.crypto.keymanager.ChannelKeys
import fr.acinq.eclair.io.{Peer, PeerConnection, Switchboard}
import fr.acinq.eclair.payment.relay.{PostRestartHtlcCleaner, Relayer}
import fr.acinq.eclair.wire.internal.channel.ChannelCodecsSpec
import fr.acinq.eclair.wire.protocol
import fr.acinq.eclair.wire.protocol._
import fr.acinq.eclair.{BlockHeight, CltvExpiry, FeatureSupport, Features, MilliSatoshiLong, NodeParams, SimpleSupervisor, TestConstants, TestDatabases, TestUtils, TimestampMilli, randomBytes32, randomKey}
import org.scalatest.funsuite.AnyFunSuite
import scodec.bits.ByteVector

import java.io.File
import java.nio.file.Files
import java.sql.{DriverManager, SQLException}
import java.util.UUID
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.concurrent.{Await, Promise}
import scala.sys.process.{Process, ProcessLogger}

class FatalDbErrorSpec extends AnyFunSuite {

  import FatalDbErrorSpec._

  /**
   * Verify that we stop when another process locks our database for too long, which can only happen when we use sqlite
   * without an exclusive lock. We run those scenarios in a separate process, since they're expected to exit.
   */
  private def verifyStops(scenario: String): String = {
    val logback = new File(TestUtils.BUILD_DIRECTORY, s"logback-${UUID.randomUUID()}.xml")
    logback.deleteOnExit()
    Files.writeString(logback.toPath,
      """<configuration>
        |  <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender"><encoder><pattern>%msg%n</pattern></encoder></appender>
        |  <root level="ERROR"><appender-ref ref="CONSOLE"/></root>
        |</configuration>""".stripMargin)
    val command = Seq(
      new File(System.getProperty("java.home"), "bin/java").getPath,
      s"-DbuildDirectory=${TestUtils.BUILD_DIRECTORY}",
      s"-Dlogback.configurationFile=${logback.getAbsolutePath}",
      "-cp", System.getProperty("java.class.path"),
      "fr.acinq.eclair.db.FatalDbErrorScenarios", scenario
    )
    val output = new StringBuffer()
    val exitCode = Process(command).!(ProcessLogger(line => output.append(line).append("\n")))
    assert(exitCode == 1, output)
    assert(output.toString.contains(locked), output)
    assert(output.toString.contains("eclair is shutting down because of a fatal database error"), output)
    output.toString
  }

  /** We must also log the data that we failed to store. */
  private def verifyStops(scenario: String, logged: ByteVector32): String = {
    val output = verifyStops(scenario)
    assert(output.linesIterator.exists(line => line.startsWith("eclair stopped while writing") && line.contains(logged.toHex)), output)
    output
  }

  test("don't stop when other processes cannot lock the database") {
    // If this stopped, we would stop running tests.
    forAllDbs { dbs =>
      val table = dbs match {
        case _: TestDatabases.TestSqliteDatabases => "pending_settlement_commands"
        case _: TestDatabases.TestPgDatabases => "local.pending_settlement_commands"
      }
      val (channelId, cmd) = (randomBytes32(), CMD_FULFILL_HTLC(0, preimage, None, None))
      val register = TestProbe()(FatalDbErrorSpec.system)
      PendingCommandsDb.safeSend(register.ref, dbs.pendingCommands, channelId, cmd)
      assert(dbs.pendingCommands.listSettlementCommands(channelId) == Seq(cmd))
      dbs.connection.createStatement().execute(s"DROP TABLE $table")
      assertThrows[SQLException](PendingCommandsDb.safeSend(register.ref, dbs.pendingCommands, channelId, cmd))
    }
    TestKit.shutdownActorSystem(FatalDbErrorSpec.system)
  }

  test("stop when the database is locked for too long") {
    // Most actors don't expect database errors and wouldn't recover from them, even when the data isn't critical.
    val output = verifyStops("configured-timeout")
    // We use a timeout that is longer than the default one, to verify that it is taken into account.
    val waited = output.linesIterator.collectFirst { case line if line.startsWith(waitedMillis) => line.stripPrefix(waitedMillis).toLong.millis }
    assert(waited.exists(_ >= configuredTimeout), output)
  }

  test("stop when a settlement command cannot be stored") {
    val output = verifyStops("settlement-command", preimage)
    // we only log writes that haven't completed
    assert(!output.contains(storedPreimage.toHex), output)
  }

  test("log every pending write when stopping") {
    verifyStops("pending-settlement-command", preimage)
  }

  test("log writes that start after we've decided to stop") {
    verifyStops("write-while-stopping", preimage)
  }

  test("stop when an on-the-fly funding preimage cannot be stored") {
    verifyStops("on-the-fly-preimage", preimage)
  }

  test("stop when a pending on-the-fly funding cannot be stored") {
    verifyStops("on-the-fly-pending", paymentHash)
  }

  test("stop when fee credit cannot be removed") {
    verifyStops("fee-credit", paymentHash)
  }

  test("stop when a channel cannot store that a revoked commitment was published") {
    // If we kept running without that channel, we would never publish our penalty transactions.
    verifyStops("revoked-commitment")
  }

  test("stop when a closed channel cannot be removed when starting") {
    // If we kept running, we wouldn't restore any channel.
    verifyStops("start-closed-channel")
  }

  test("stop when obsolete settlement commands cannot be removed when starting") {
    // If we kept running, we would never finish starting.
    verifyStops("start-obsolete-settlement-command")
  }

}

object FatalDbErrorSpec {
  val preimage: ByteVector32 = ByteVector32.One
  val paymentHash: ByteVector32 = Crypto.sha256(preimage)
  val storedPreimage: ByteVector32 = ByteVector32(ByteVector.fill(32)(0xab))
  // Printed by scenarios once they've been initialized, to verify that we don't stop before that.
  val locked = "the database is now locked"
  val waitedMillis = "stopped after waiting (ms): "
  val configuredTimeout: FiniteDuration = 7 seconds

  private lazy val system: ActorSystem = ActorSystem("fatal-db-error-spec")
}

/** Standalone application that runs scenarios where another process locks the database. */
object FatalDbErrorScenarios {

  import FatalDbErrorSpec._

  private val STILL_RUNNING = 42

  implicit lazy val system: ActorSystem = ActorSystem("fatal-db-error")

  private lazy val datadir = new File(TestUtils.BUILD_DIRECTORY, s"sqlite_test_${UUID.randomUUID()}")

  private lazy val db = Databases.sqlite(datadir, None, exclusiveLock = false, busyTimeout = 1 second)

  private def lockDatabase(): Unit = {
    val statement = DriverManager.getConnection(s"jdbc:sqlite:${new File(datadir, "eclair.sqlite")}").createStatement()
    statement.execute("BEGIN IMMEDIATE")
    println(locked)
  }

  private def useConfiguredTimeout(): Unit = {
    val config = ConfigFactory.parseString(s"sqlite { exclusive-lock = false, busy-timeout = ${configuredTimeout.toMillis} milliseconds }").withFallback(ConfigFactory.load().getConfig("eclair.db"))
    val db = Databases.init(config, UUID.randomUUID(), datadir)
    lockDatabase()
    val remoteNodeId = randomKey().publicKey
    val start = System.nanoTime()
    Runtime.getRuntime.addShutdownHook(new Thread(() => println(s"$waitedMillis${(System.nanoTime() - start).nanos.toMillis}")))
    db.peers.addOrUpdatePeer(remoteNodeId, NodeAddress.fromParts("127.0.0.1", 9735).get, Features.empty)
  }

  private def settlementCommand(): Unit = {
    PendingCommandsDb.safeSend(system.deadLetters, db.pendingCommands, randomBytes32(), CMD_FULFILL_HTLC(0, storedPreimage, None, None))
    lockDatabase()
    PendingCommandsDb.safeSend(system.deadLetters, db.pendingCommands, randomBytes32(), CMD_FULFILL_HTLC(1, preimage, None, None))
  }

  /** Another actor stops eclair while we're still trying to write. */
  private def pendingSettlementCommand(): Unit = {
    val pendingCommands = db.pendingCommands
    val register = TestProbe()
    lockDatabase()
    new Thread(() => PendingCommandsDb.safeSend(register.ref, pendingCommands, randomBytes32(), CMD_FULFILL_HTLC(0, preimage, None, None))).start()
    // The command is sent to the channel right before writing it to the database.
    register.expectMsgType[Register.Forward[CMD_FULFILL_HTLC]]
    FatalDbError.stop(new SQLException("database is locked"))
  }

  /** Actors keep running until the JVM has run its shutdown hooks. */
  private def writeWhileStopping(): Unit = {
    require(db.lockFile_opt.nonEmpty)
    lockDatabase()
    Runtime.getRuntime.addShutdownHook(new Thread(() => FatalDbError.logIfStopped(s"preimage=${preimage.toHex}")(println("writing"))))
    FatalDbError.stop(new SQLException("database is locked"))
  }

  private def onTheFlyPreimage(): Unit = {
    val nodeParams = TestConstants.Bob.nodeParams.copy(db = db)
    val initialized = Promise[akka.Done]()
    val relayer = system.actorOf(Relayer.props(nodeParams, system.deadLetters, system.deadLetters, system.deadLetters, None, Some(initialized)))
    relayer ! PostRestartHtlcCleaner.Init(Nil)
    Await.result(initialized.future, 30 seconds)
    lockDatabase()
    val upstream = UpdateAddHtlc(randomBytes32(), 17, 50_000 msat, paymentHash, CltvExpiry(800_000), TestConstants.emptyOnionPacket, None, accountable = false, None)
    val downstream = UpdateAddHtlc(randomBytes32(), 21, 45_000 msat, paymentHash, CltvExpiry(799_000), TestConstants.emptyOnionPacket, None, accountable = false, Some(LiquidityAds.FundingFee(1000 msat, TxId(randomBytes32()))))
    val origin = Origin.Hot(system.deadLetters, Upstream.Hot.Channel(upstream, TimestampMilli.now(), randomKey().publicKey, 0.1))
    relayer ! RES_ADD_SETTLED(origin, randomKey().publicKey, downstream, HtlcResult.RemoteFulfill(UpdateFulfillHtlc(downstream.channelId, downstream.id, preimage)))
    Thread.sleep(15_000)
  }

  private def signPurchase(createPurchase: LiquidityAds.PaymentDetails => LiquidityAds.Purchase): Unit = {
    val nodeParams = TestConstants.Alice.nodeParams.copy(db = db)
      .modify(_.features.activated).using(_ ++ Map(Features.DualFunding -> FeatureSupport.Optional, Features.Splicing -> FeatureSupport.Optional, Features.OnTheFlyFunding -> FeatureSupport.Optional))
    val remoteInit = protocol.Init(nodeParams.features.initFeatures())
    val remoteNodeId = randomKey().publicKey
    val channelFactory = new Peer.ChannelFactory {
      override def spawn(context: ActorContext, remoteNodeId: PublicKey, channelKeys: ChannelKeys): ActorRef = system.deadLetters
    }
    val (peerConnection, probe) = (TestProbe(), TestProbe())
    val peer = TestFSMRef(new Peer(nodeParams, remoteNodeId, new DummyOnChainWallet(), channelFactory, system.deadLetters, system.deadLetters, system.deadLetters.toTyped, system.deadLetters.toTyped))
    peer ! Peer.Init(Set.empty, Map.empty)
    peer ! PeerConnection.ConnectionReady(peerConnection.ref, remoteNodeId, NodeAddress.fromParts("0.0.0.0", 9735).get, outgoing = true, remoteInit, remoteInit)
    peer ! Peer.ProposeOnTheFlyFunding(probe.ref.toTyped, 50_000_000 msat, paymentHash, CltvExpiry(nodeParams.currentBlockHeight + 144), TestConstants.emptyOnionPacket, Nil, None, Upstream.Local(UUID.randomUUID()))
    probe.expectMsg(Peer.ProposeOnTheFlyFundingResponse.Proposed)
    lockDatabase()
    peer ! Peer.LiquidityPurchaseSigned(randomBytes32(), TxId(randomBytes32()), 0, 1 msat, createPurchase(LiquidityAds.PaymentDetails.FromFutureHtlc(paymentHash :: Nil)))
  }

  private class ChannelFixture extends TestKit(system) with ChannelStateTestsBase

  private def revokedCommitment(): Unit = {
    val f = new ChannelFixture()
    val setup = f.init(nodeParamsA = TestConstants.Alice.nodeParams.copy(db = db))
    import setup._
    f.reachNormal(setup)
    f.addHtlc(10_000_000 msat, alice, bob, alice2bob, bob2alice)
    f.crossSign(alice, bob, alice2bob, bob2alice)
    val revokedTx = bob.signCommitTx()
    f.addHtlc(10_000_000 msat, alice, bob, alice2bob, bob2alice)
    f.crossSign(alice, bob, alice2bob, bob2alice)
    require(alice.stateName == NORMAL)
    lockDatabase()
    alice ! WatchFundingSpentTriggered(revokedTx)
  }

  /** We use the same supervision as [[fr.acinq.eclair.Setup]]. */
  private def startClosedChannel(): Unit = {
    val nodeParams = TestConstants.Alice.nodeParams.copy(db = db)
    val commitTx = Transaction(2, TxIn(OutPoint(TxId(randomBytes32()), 0), Nil, 0) :: Nil, TxOut(10_000 sat, Nil) :: Nil, 0)
    val revokedCommitPublished = RevokedCommitPublished(commitTx, None, None, Set.empty, Set.empty, Map(commitTx.txIn.head.outPoint -> commitTx))
    val channel = DATA_CLOSING(ChannelCodecsSpec.normal.commitments, BlockHeight(0), ByteVector.empty, Nil, revokedCommitPublished = revokedCommitPublished :: Nil)
    require(Helpers.Closing.isClosed(channel, None).nonEmpty)
    nodeParams.db.channels.addOrUpdateChannel(channel)
    lockDatabase()
    val switchboard = system.actorOf(SimpleSupervisor.props(Switchboard.props(nodeParams, (_, _) => system.deadLetters), "switchboard", SupervisorStrategy.Resume))
    switchboard ! Switchboard.Init(Seq(channel.withChannelKeys(nodeParams)))
    Thread.sleep(15_000)
  }

  /** We use the same supervision as [[fr.acinq.eclair.Setup]]. */
  private def startObsoleteSettlementCommand(): Unit = {
    val nodeParams = TestConstants.Alice.nodeParams.copy(db = db)
    nodeParams.db.pendingCommands.addSettlementCommand(randomBytes32(), CMD_FULFILL_HTLC(0, preimage, None, None))
    lockDatabase()
    val initialized = Promise[akka.Done]()
    val relayer = system.actorOf(SimpleSupervisor.props(Relayer.props(nodeParams, system.deadLetters, system.deadLetters, system.deadLetters, None, Some(initialized)), "relayer", SupervisorStrategy.Resume))
    relayer ! PostRestartHtlcCleaner.Init(Nil)
    Await.result(initialized.future, 15 seconds)
  }

  def main(args: Array[String]): Unit = {
    try {
      args.head match {
        case "configured-timeout" => useConfiguredTimeout()
        case "settlement-command" => settlementCommand()
        case "pending-settlement-command" => pendingSettlementCommand()
        case "write-while-stopping" => writeWhileStopping()
        case "on-the-fly-preimage" => onTheFlyPreimage()
        case "on-the-fly-pending" => signPurchase(LiquidityAds.Purchase.Standard(100_000 sat, LiquidityAds.Fees(1000 sat, 500 sat), _))
        case "fee-credit" => signPurchase(LiquidityAds.Purchase.WithFeeCredit(100_000 sat, LiquidityAds.Fees(1000 sat, 500 sat), 1000 msat, _))
        case "revoked-commitment" => revokedCommitment()
        case "start-closed-channel" => startClosedChannel()
        case "start-obsolete-settlement-command" => startObsoleteSettlementCommand()
      }
    } catch {
      case t: Throwable => t.printStackTrace()
    }
    Runtime.getRuntime.halt(STILL_RUNNING)
  }

}
