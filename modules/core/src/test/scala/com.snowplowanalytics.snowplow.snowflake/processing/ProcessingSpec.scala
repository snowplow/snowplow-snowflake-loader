/*
 * Copyright (c) 2014-present Snowplow Analytics Ltd. All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */

package com.snowplowanalytics.snowplow.snowflake.processing

import cats.effect.{IO, Unique}
import cats.syntax.traverse._
import cats.effect.testing.specs2.CatsEffect
import cats.effect.testkit.TestControl
import com.snowplowanalytics.snowplow.analytics.scalasdk.Event
import com.snowplowanalytics.snowplow.snowflake.{MockEnvironment, RuntimeService}
import com.snowplowanalytics.snowplow.snowflake.MockEnvironment.{Action, Mocks, Response}
import com.snowplowanalytics.snowplow.streams.TokenedEvents
import com.github.luben.zstd.ZstdOutputStream
import com.snowplowanalytics.snowplow.streams.compression.{CompressorFactory, DecompressionConfig}
import fs2.{Chunk, Stream}
import net.snowflake.ingest.utils.{ErrorCode, SFException}
import org.specs2.Specification

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.Instant
import scala.concurrent.duration.DurationLong

class ProcessingSpec extends Specification with CatsEffect {
  import ProcessingSpec._

  def is = s2"""
  The snowflake loader should:
    Insert events to Snowflake and ack the events $e1
    Emit BadRows when there are badly formatted events $e2
    Write good batches and bad events when input contains both $e3
    Alter the Snowflake table when the Channel reports missing columns, then write again on a channel opened after the alter $e4
    Emit BadRows when the Channel reports a problem with the data $e5
    Abort processing and don't ack events when the Channel reports a runtime error $e6
    Reset the Channel when the Channel reports the channel has become invalid $e7
    Mark app as unhealthy when sinking badrows fails $e8
    Mark app as unhealthy when writing to the Channel fails with runtime exception $e9
    Mark app as unhealthy when writing to the Channel fails SDK internal error exception $e10
    Decompress and insert zstd compressed events $e11
    Fail a corrupt zstd payload as a loader parsing error $e12
    Decompress and insert gzip compressed events $e13
    Decompress and insert mixed plain, zstd, and gzip events $e14
    Fail an oversized decompressed record as a size violation and insert the rest $e15
    Attribute each write failure to the event at its index in the rows written $e16
  """

  def e1 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val io = runTest(inputEvents(count = 2, good(optCollectorTstamp = Option(collectorTstamp)))) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(4),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.AddedGoodCountMetric(4),
          Action.AddedBadCountMetric(0),
          Action.Checkpointed(List(inputs(0).ack, inputs(1).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e2 =
    runTest(inputEvents(count = 3, badlyFormatted)) { case (inputs, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.SentToBad(6),
          Action.AddedGoodCountMetric(0),
          Action.AddedBadCountMetric(6),
          Action.Checkpointed(List(inputs(0).ack, inputs(1).ack, inputs(2).ack))
        )
      )
    }

  def e3 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val toInputs = for {
      bads <- inputEvents(count = 3, badlyFormatted)
      goods <- inputEvents(count = 3, good(optCollectorTstamp = Option(collectorTstamp)))
    } yield bads.zip(goods).map { case (bad, good) =>
      TokenedEvents(bad.events ++ good.events, good.ack)
    }
    val io = runTest(toInputs) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(6),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.SentToBad(6),
          Action.AddedGoodCountMetric(6),
          Action.AddedBadCountMetric(6),
          Action.Checkpointed(List(inputs(0).ack, inputs(1).ack, inputs(2).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e4 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val mocks = Mocks.default.copy(
      channelResponses = List(
        Response.Success(
          Channel.WriteResult.WriteFailures(
            List(
              Channel.WriteFailure(0L, List("unstruct_event_xyz_1", "contexts_abc_2"), newSFException(ErrorCode.INVALID_FORMAT_ROW))
            )
          )
        ),
        Response.Success(Channel.WriteResult.WriteFailures(Nil))
      )
    )
    val io = runTest(inputEvents(count = 1, good(optCollectorTstamp = Option(collectorTstamp))), mocks) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(1),
          Action.AlterTableAddedColumns(List("unstruct_event_xyz_1", "contexts_abc_2")),
          Action.ClosedChannel,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(1),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.AddedGoodCountMetric(2),
          Action.AddedBadCountMetric(0),
          Action.Checkpointed(List(inputs(0).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e5 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val mocks = Mocks.default.copy(
      channelResponses = List(
        Response.Success(
          Channel.WriteResult.WriteFailures(
            List(
              Channel.WriteFailure(0L, Nil, newSFException(ErrorCode.INVALID_FORMAT_ROW))
            )
          )
        ),
        Response.Success(Channel.WriteResult.WriteFailures(Nil))
      )
    )
    val io = runTest(inputEvents(count = 1, good(optCollectorTstamp = Option(collectorTstamp))), mocks) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(1),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.SentToBad(1),
          Action.AddedGoodCountMetric(1),
          Action.AddedBadCountMetric(1),
          Action.Checkpointed(List(inputs(0).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e6 = {
    val mocks = Mocks.default.copy(
      channelResponses = List(
        Response.Success(
          Channel.WriteResult.WriteFailures(
            List(
              Channel.WriteFailure(0L, Nil, newSFException(ErrorCode.INTERNAL_ERROR))
            )
          )
        ),
        Response.Success(Channel.WriteResult.WriteFailures(Nil))
      )
    )

    runTest(inputEvents(count = 1, good()), mocks) { case (_, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain.handleError(_ => ())
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(1),
          Action.BecameUnhealthy(RuntimeService.Snowflake)
        )
      )
    }
  }

  def e7 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val mocks = Mocks.default.copy(
      channelResponses = List(
        Response.Success(Channel.WriteResult.ChannelIsInvalid),
        Response.Success(Channel.WriteResult.WriteFailures(Nil))
      )
    )
    val io = runTest(inputEvents(count = 1, good(optCollectorTstamp = Option(collectorTstamp))), mocks) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.ClosedChannel,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(2),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.AddedGoodCountMetric(2),
          Action.AddedBadCountMetric(0),
          Action.Checkpointed(List(inputs(0).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e8 = {
    val mocks = Mocks.default.copy(
      badSinkResponse = Response.ExceptionThrown(new RuntimeException("Some error when sinking bad data"))
    )

    runTest(inputEvents(count = 1, badlyFormatted), mocks) { case (_, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain.voidError
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.BecameUnhealthy(RuntimeService.BadSink)
        )
      )
    }
  }

  def e9 = {
    val mocks = Mocks.default.copy(
      channelResponses = List(Response.ExceptionThrown(new RuntimeException("Some error when writing to the Channel")))
    )

    runTest(inputEvents(count = 1, good()), mocks) { case (_, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain.voidError
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.BecameUnhealthy(RuntimeService.Snowflake)
        )
      )
    }
  }

  def e10 = {
    val mocks = Mocks.default.copy(
      channelResponses = List(
        Response.Success(
          Channel.WriteResult.WriteFailures(
            List(
              Channel.WriteFailure(0L, List.empty, newSFException(ErrorCode.INTERNAL_ERROR))
            )
          )
        )
      )
    )

    runTest(inputEvents(count = 1, good()), mocks) { case (_, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain.voidError
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(1),
          Action.BecameUnhealthy(RuntimeService.Snowflake)
        )
      )
    }
  }

  def e11 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val io = runTest(inputEvents(count = 2, goodZstdCompressed(optCollectorTstamp = Option(collectorTstamp)))) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(4),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.AddedGoodCountMetric(4),
          Action.AddedBadCountMetric(0),
          Action.Checkpointed(List(inputs(0).ack, inputs(1).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e12 =
    runTest(inputEvents(count = 1, corruptZstdCompressed)) { case (inputs, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.SentToBad(1),
          Action.AddedGoodCountMetric(0),
          Action.AddedBadCountMetric(1),
          Action.Checkpointed(List(inputs(0).ack))
        )
      )
    }

  def e13 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val io = runTest(inputEvents(count = 2, goodGzipCompressed(optCollectorTstamp = Option(collectorTstamp)))) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(4),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.AddedGoodCountMetric(4),
          Action.AddedBadCountMetric(0),
          Action.Checkpointed(List(inputs(0).ack, inputs(1).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e14 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val io = runTest(inputEvents(count = 2, goodMixed(optCollectorTstamp = Option(collectorTstamp)))) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(6),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.AddedGoodCountMetric(6),
          Action.AddedBadCountMetric(0),
          Action.Checkpointed(List(inputs(0).ack, inputs(1).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e15 = {
    val collectorTstamp = Instant.parse("2023-10-24T10:00:00.000Z")
    val processTime     = Instant.parse("2023-10-24T10:00:42.123Z")
    val mocks = Mocks.default.copy(
      decompression = DecompressionConfig(maxBytesInBatch = 5242880, maxBytesSinglePayload = 1000)
    )
    val io = runTest(
      inputEvents(count = 1, goodWithOversizedRecord(optCollectorTstamp = Option(collectorTstamp), oversizedBytes = 2000)),
      mocks
    ) { case (inputs, control) =>
      for {
        _ <- IO.sleep(processTime.toEpochMilli.millis)
        _ <- Processing.stream(control.environment).compile.drain
        state <- control.state.get
      } yield state should beEqualTo(
        Vector(
          Action.InitEventsTable,
          Action.OpenedChannel,
          Action.WroteRowsToSnowflake(1),
          Action.SetE2ELatencyMetric(42123.millis),
          Action.SentToBad(1),
          Action.AddedGoodCountMetric(1),
          Action.AddedBadCountMetric(1),
          Action.Checkpointed(List(inputs(0).ack))
        )
      )
    }
    TestControl.executeEmbed(io)
  }

  def e16 = {
    val mocks = Mocks.default.copy(
      channelResponses = List(
        Response.Success(
          Channel.WriteResult.WriteFailures(
            List(
              Channel.WriteFailure(1L, List("unstruct_event_xyz_1"), newSFException(ErrorCode.INVALID_FORMAT_ROW)),
              Channel.WriteFailure(2L, List("unstruct_event_xyz_1"), newSFException(ErrorCode.INVALID_FORMAT_ROW)),
              Channel.WriteFailure(3L, Nil, newSFException(ErrorCode.INVALID_FORMAT_ROW))
            )
          )
        ),
        Response.Success(
          Channel.WriteResult.WriteFailures(
            List(
              Channel.WriteFailure(1L, Nil, newSFException(ErrorCode.INVALID_FORMAT_ROW))
            )
          )
        )
      )
    )
    runTest(inputEvents(count = 3, good()), mocks) { case (_, control) =>
      for {
        _ <- Processing.stream(control.environment).compile.drain
        written <- control.writtenRows.get
        sentToBad <- control.sentToBad.get
      } yield {
        val eventIds = written.map(_.map(_("event_id").toString))
        val badRows  = sentToBad.map(new String(_, StandardCharsets.UTF_8))
        val badIds   = eventIds.flatten.toSet.filter(id => badRows.exists(_.contains(id)))
        (eventIds.map(_.size) must beEqualTo(Vector(6, 2))).toResult and
          (eventIds(1).toSet must beEqualTo(Set(eventIds(0)(1), eventIds(0)(2)))).toResult and
          (badRows.size must beEqualTo(2)).toResult and
          (badIds must beEqualTo(Set(eventIds(0)(3), eventIds(1)(1)))).toResult
      }
    }
  }

}

object ProcessingSpec {

  def runTest[A](
    toInputs: IO[List[TokenedEvents]],
    mocks: Mocks = Mocks.default
  )(
    f: (List[TokenedEvents], MockEnvironment) => IO[A]
  ): IO[A] =
    toInputs.flatMap { inputs =>
      MockEnvironment.build(inputs, mocks).use { control =>
        f(inputs, control)
      }
    }

  def inputEvents(count: Long, source: IO[TokenedEvents]): IO[List[TokenedEvents]] =
    Stream
      .eval(source)
      .repeat
      .take(count)
      .compile
      .toList

  def good(optCollectorTstamp: Option[Instant] = None): IO[TokenedEvents] =
    for {
      ack <- IO.unique
      eventId1 <- IO.randomUUID
      eventId2 <- IO.randomUUID
      now <- IO.realTimeInstant
      collectorTstamp = optCollectorTstamp.fold(now)(identity)
    } yield {
      val event1 = Event.minimal(eventId1, collectorTstamp, "0.0.0", "0.0.0")
      val event2 = Event.minimal(eventId2, collectorTstamp, "0.0.0", "0.0.0")
      val serialized = Chunk(event1, event2).map { e =>
        ByteBuffer.wrap(e.toTsv.getBytes(StandardCharsets.UTF_8))
      }
      TokenedEvents(serialized, ack)
    }

  def badlyFormatted: IO[TokenedEvents] =
    IO.unique.map { token =>
      val serialized = Chunk("nonsense1", "nonsense2").map(s => ByteBuffer.wrap(s.getBytes(StandardCharsets.UTF_8)))
      TokenedEvents(serialized, token)
    }

  private val zstdFactory = CompressorFactory.zstd(3)
  private val gzipFactory = CompressorFactory.gzip(6)

  def goodZstdCompressed(optCollectorTstamp: Option[Instant] = None): IO[TokenedEvents] =
    mkEvents(2, optCollectorTstamp).flatMap { case (ack, bytes) =>
      compress(zstdFactory, bytes).map(compressed => TokenedEvents(Chunk(compressed), ack))
    }

  def goodGzipCompressed(optCollectorTstamp: Option[Instant] = None): IO[TokenedEvents] =
    mkEvents(2, optCollectorTstamp).flatMap { case (ack, bytes) =>
      compress(gzipFactory, bytes).map(compressed => TokenedEvents(Chunk(compressed), ack))
    }

  def goodMixed(optCollectorTstamp: Option[Instant] = None): IO[TokenedEvents] =
    mkEvents(3, optCollectorTstamp).flatMap { case (ack, bytes) =>
      for {
        zstdCompressed <- compress(zstdFactory, List(bytes(1)))
        gzipCompressed <- compress(gzipFactory, List(bytes(2)))
      } yield TokenedEvents(Chunk(ByteBuffer.wrap(bytes(0)), zstdCompressed, gzipCompressed), ack)
    }

  private def mkEvents(n: Int, optCollectorTstamp: Option[Instant]): IO[(Unique.Token, List[Array[Byte]])] =
    for {
      ack <- IO.unique
      ids <- List.fill(n)(IO.randomUUID).sequence
      now <- IO.realTimeInstant
      collectorTstamp = optCollectorTstamp.fold(now)(identity)
    } yield {
      val bytes = ids.map(id => Event.minimal(id, collectorTstamp, "0.0.0", "0.0.0").toTsv.getBytes(StandardCharsets.UTF_8))
      (ack, bytes)
    }

  private def compress(factory: CompressorFactory, tsvBytes: List[Array[Byte]]): IO[ByteBuffer] =
    factory.resource[IO].use { compressor =>
      IO {
        compressor.reset(payloadVersion = 1, targetSize = 1000000)
        tsvBytes.foreach { bytes =>
          val _ = compressor.addRecord(bytes, 0, bytes.length)
        }
        compressor.result
      }
    }

  def corruptZstdCompressed: IO[TokenedEvents] =
    IO.unique.map { token =>
      val baos = new java.io.ByteArrayOutputStream()
      val zstd = new ZstdOutputStream(baos)
      zstd.write(1)
      zstd.write(1)
      val sizeBytes = ByteBuffer.allocate(4)
      sizeBytes.order(java.nio.ByteOrder.BIG_ENDIAN)
      sizeBytes.putInt(10)
      zstd.write(sizeBytes.array())
      zstd.write(Array[Byte](1, 2, 3))
      zstd.close()
      TokenedEvents(Chunk(ByteBuffer.wrap(baos.toByteArray)), token)
    }

  // A compressed batch with one parseable event and one arbitrarily large record that
  // the decompressor will reject as exceeding `maxBytesSinglePayload`.
  def goodWithOversizedRecord(optCollectorTstamp: Option[Instant] = None, oversizedBytes: Int): IO[TokenedEvents] =
    for {
      ack <- IO.unique
      id <- IO.randomUUID
      now <- IO.realTimeInstant
      collectorTstamp = optCollectorTstamp.fold(now)(identity)
      goodTsv         = Event.minimal(id, collectorTstamp, "0.0.0", "0.0.0").toTsv.getBytes(StandardCharsets.UTF_8)
      oversized       = Array.fill[Byte](oversizedBytes)('a'.toByte)
      compressed <- compress(zstdFactory, List(goodTsv, oversized))
    } yield TokenedEvents(Chunk(compressed), ack)

  // Helper to create a SFException, and remove the stacktrace so we don't clutter our test logs.
  private def newSFException(errorCode: ErrorCode): SFException = {
    val t = new SFException(errorCode)
    t.setStackTrace(Array()) // don't clutter our test logs
    t
  }

}
