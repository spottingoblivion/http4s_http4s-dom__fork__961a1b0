/*
 * Copyright 2021 http4s.org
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

package org.http4s.dom

import cats.Foldable
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.DeferredSink
import cats.effect.kernel.Resource
import cats.effect.std.Dispatcher
import cats.effect.std.Queue
import cats.effect.syntax.all._
import cats.syntax.all._
import fs2.INothing
import org.http4s.Method
import org.http4s.client.websocket.WSDataFrame
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import org.scalajs.dom.CloseEvent
import org.scalajs.dom.MessageEvent
import org.scalajs.dom.WebSocket
import scodec.bits.ByteVector

import scala.scalajs.js
import scala.concurrent.duration._
import java.util.concurrent.TimeoutException

final class WSException private[dom] (
    private[dom] val reason: String
) extends RuntimeException(reason)

/**
 * WebSocket client for browser environments with built-in timeout handling
 * to prevent infinite waiting scenarios.
 * 
 * Example usage:
 * {{{
 * // Using default timeouts
 * val client = WSClient[IO]
 * 
 * // Using custom timeouts
 * val customClient = WSClient[IO](WSClient.Config(
 *   closeTimeout = 10.seconds,
 *   connectionTimeout = 5.seconds,
 *   receiveTimeout = Some(60.seconds)
 * ))
 * 
 * // Connect and handle timeouts
 * customClient.connectHighLevel(request).use { conn =>
 *   // Connection will timeout if not established within connectionTimeout
 *   // Receives will timeout if receiveTimeout is set
 *   // Close operations will timeout after closeTimeout
 *   conn.send(WSFrame.Text("Hello")) *>
 *   conn.receive.flatMap {
 *     case Some(frame) => IO.println(s"Received: $frame")
 *     case None => IO.println("Connection closed")
 *   }
 * }
 * }}}
 */
object WSClient {

  /**
   * Configuration for WebSocket client with timeout settings
   * @param closeTimeout Maximum time to wait for a websocket to close gracefully (default: 30s)
   * @param connectionTimeout Maximum time to wait for connection establishment (default: 10s)
   * @param receiveTimeout Optional maximum time to wait for receiving messages (default: None - no timeout)
   */
  case class Config(
    closeTimeout: FiniteDuration = 30.seconds,
    connectionTimeout: FiniteDuration = 10.seconds,
    receiveTimeout: Option[FiniteDuration] = None
  )

  def apply[F[_]](implicit F: Async[F]): WSClient[F] = apply(Config())

  def apply[F[_]](config: Config)(implicit F: Async[F]): WSClient[F] = new WSClient[F] {
    def connectHighLevel(request: WSRequest): Resource[F, WSConnection[F]] =
      for {
        dispatcher <- Dispatcher[F]
        messages <- Queue.unbounded[F, Option[MessageEvent]].toResource
        drained <- F.deferred[Unit].toResource
        error <- F.deferred[Either[Throwable, INothing]].toResource
        closeF <- F.deferred[WSFrame.Close].toResource
        close = (closeF: DeferredSink[F, WSFrame.Close]).contramap[CloseEvent] { e =>
          WSFrame.Close(e.code, e.reason)
        }
        ws <- Resource.makeCase {
          F.async_[WebSocket] { cb =>
            if (request.method != Method.GET)
              cb(Left(new IllegalArgumentException("Must be GET Request")))
            if (!request.headers.isEmpty)
              cb(Left(new IllegalArgumentException("Custom headers are not supported")))

            val ws = new WebSocket(request.uri.renderString)
            ws.binaryType = "arraybuffer" // the default is blob

            ws.onopen = { _ =>
              ws.onerror = // replace the error handler
                e =>
                  dispatcher.unsafeRunAndForget(error.complete(Left(js.JavaScriptException(e))))
              cb(Right(ws))
            }

            ws.onerror = e => cb(Left(js.JavaScriptException(e)))
            ws.onmessage = e =>
              dispatcher.unsafeRunAndForget(F.delay {
                e.data match {
                  case b: js.typedarray.ArrayBuffer =>
                    println(s"receiving msg ${ByteVector.fromJSArrayBuffer(b)}")
                  case _ => println(s"receiving msg ${e.data}")
                }
              } *> messages.offer(Some(e)))
            ws.onclose = e =>
              dispatcher.unsafeRunAndForget(
                F.delay(println("closed")) *> messages.offer(None) *> close.complete(e))
          }.timeoutTo(
            config.connectionTimeout,
            F.raiseError(new TimeoutException(s"WebSocket connection timed out after ${config.connectionTimeout}"))
          )
        } {
          case (ws, exitCase) =>
            val reason = exitCase match {
              case Resource.ExitCase.Succeeded =>
                None
              case Resource.ExitCase.Errored(ex: WSException) =>
                Some(ex.reason)
              case Resource.ExitCase.Errored(ex) =>
                val reason = ex.toString
                // reason must be no longer than 123 bytes of UTF-8 text
                // UTF-8 character is max 4 bytes so we can fast-path
                if (reason.length <= 30 || reason.getBytes.length <= 123)
                  Some(reason)
                else
                  None
              case Resource.ExitCase.Canceled =>
                Some("canceled")
            }

            // Add timeout to close operation to prevent infinite waiting
            F.async_[CloseEvent] { cb =>
              ws.onerror = e => cb(Left(js.JavaScriptException(e)))
              ws.onclose = e => cb(Right(e))
              reason match { // 1000 "normal closure" is only code supported in browser
                case Some(reason) => ws.close(1000, reason)
                case None => ws.close(1000)
              }
            }.timeoutTo(
              config.closeTimeout,
              // On timeout, force close the websocket and complete with a synthetic close event
              F.delay {
                println(s"WebSocket close timed out after ${config.closeTimeout}, forcing close")
                // Force the websocket to close state if still connecting or open
                if (ws.readyState == WebSocket.CONNECTING || ws.readyState == WebSocket.OPEN) {
                  try {
                    ws.close(1006, "Close timeout - forced closure")
                  } catch {
                    case _: Throwable => // Ignore errors during forced close
                  }
                }
                // Return a synthetic close event indicating abnormal closure
                new CloseEvent("close", new js.Object {
                  val code = 1006 // Abnormal closure
                  val reason = "Close timeout - forced closure"
                  val wasClean = false
                }.asInstanceOf[js.Dynamic].asInstanceOf[org.scalajs.dom.CloseEventInit])
              }
            ).flatMap(close.complete(_)) *> messages.offer(None)
        }
      } yield new WSConnection[F] {

        def closeFrame: Deferred[F, WSFrame.Close] = closeF

        def receive: F[Option[WSDataFrame]] =
          val baseReceive = drained
            .get
            .race(messages.take.flatMap[Option[WSDataFrame]] {
              case None => drained.complete(()).as(none)
              case Some(e) =>
                e.data match {
                  case s: String => WSFrame.Text(s).some.pure.widen
                  case b: js.typedarray.ArrayBuffer =>
                    WSFrame.Binary(ByteVector.fromJSArrayBuffer(b)).some.pure.widen
                  case _ =>
                    F.raiseError(
                      new WSException(s"Unsupported data: ${js.typeOf(e.data)}")
                    )
                }
            })
            .map(_.toOption.flatten)
            .race(error.get.rethrow)
            .map(_.merge)

          // Apply receive timeout if configured
          config.receiveTimeout match {
            case Some(timeout) =>
              baseReceive.timeoutTo(
                timeout,
                F.delay {
                  println(s"WebSocket receive timed out after $timeout")
                  none[WSDataFrame]
                }
              )
            case None => baseReceive
          }

        def send(wsf: WSDataFrame): F[Unit] = errorOr {
          println("send msg")
          wsf match {
            case WSFrame.Text(data, true) => F.delay(ws.send(data))
            case WSFrame.Binary(data, true) => F.delay(ws.send(data.toJSArrayBuffer))
            case _ =>
              F.raiseError(new IllegalArgumentException("DataFrames cannot be fragmented"))
          }
        }

        def sendClose(reason: String): F[Unit] = errorOr {
          F.async_[Unit] { cb =>
            // Check if websocket is already closed
            if (ws.readyState == WebSocket.CLOSED) {
              cb(Right(()))
            } else {
              // Set up handlers for close completion
              val closeHandler: js.Function1[CloseEvent, Unit] = _ => cb(Right(()))
              val errorHandler: js.Function1[js.Any, Unit] = e => cb(Left(js.JavaScriptException(e)))
              
              ws.addEventListener("close", closeHandler)
              ws.addEventListener("error", errorHandler)
              
              // Initiate close with reason
              try {
                ws.close(1000, reason.take(123)) // Ensure reason fits in 123 bytes
              } catch {
                case e: Throwable => cb(Left(e))
              }
            }
          }.timeoutTo(
            config.closeTimeout,
            F.delay {
              println(s"sendClose timed out after ${config.closeTimeout}, forcing close")
              if (ws.readyState != WebSocket.CLOSED) {
                try {
                  ws.close(1006, "Close timeout")
                } catch {
                  case _: Throwable => () // Ignore errors
                }
              }
            }
          )
        }

        private def errorOr(fu: F[Unit]): F[Unit] = error.tryGet.flatMap {
          case Some(error) => F.rethrow[Unit, Throwable](error.pure.widen)
          case None => fu
        }

        def sendMany[G[_]: Foldable, A <: WSDataFrame](wsfs: G[A]): F[Unit] =
          wsfs.foldMapM(send(_))

        def subprocotol: Option[String] = Option(ws.protocol).filter(_.nonEmpty)

        /**
         * Check if the websocket connection is healthy (not in closing/closed state).
         * This can be used to monitor connection health and detect stuck connections.
         * 
         * @return true if the connection is OPEN or CONNECTING, false otherwise
         */
        def isHealthy: F[Boolean] = F.delay {
          ws.readyState == WebSocket.OPEN || ws.readyState == WebSocket.CONNECTING
        }

        /**
         * Force close the websocket connection immediately without waiting.
         * This method should be used as a last resort when normal close operations
         * are not responding or timing out.
         * 
         * Unlike sendClose, this method:
         * - Does not wait for acknowledgment
         * - Does not respect the closeTimeout
         * - Uses error code 1006 (Abnormal Closure)
         * - Ignores any errors that occur during the close attempt
         */
        def forceClose: F[Unit] = F.delay {
          if (ws.readyState != WebSocket.CLOSED) {
            try {
              ws.close(1006, "Forced closure")
            } catch {
              case _: Throwable => () // Ignore any errors during force close
            }
          }
        }
      }
  }

}
