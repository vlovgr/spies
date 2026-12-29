/*
 * Copyright 2025 Magine Pro
 * Copyright 2026 Viktor Rudebeck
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

package spies.internal

import cats.effect.IO
import com.comcast.ip4s.GenSocketAddress
import com.comcast.ip4s.IpAddress
import com.comcast.ip4s.SocketAddress
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import fs2.io.net.Socket
import fs2.io.net.SocketOption

/**
  * Waits before every write, and otherwise uses another socket.
  */
final class SlowSocket(socket: Socket[IO], beforeWrite: IO[Unit]) extends Socket[IO] {
  override def address: GenSocketAddress = socket.address

  override def endOfInput: IO[Unit] = socket.endOfInput

  override def endOfOutput: IO[Unit] = socket.endOfOutput

  override def getOption[A](key: SocketOption.Key[A]): IO[Option[A]] = socket.getOption(key)

  override def peerAddress: GenSocketAddress = socket.peerAddress

  override def read(maxBytes: Int): IO[Option[Chunk[Byte]]] = socket.read(maxBytes)

  override def readN(numBytes: Int): IO[Chunk[Byte]] = socket.readN(numBytes)

  override def reads: Stream[IO, Byte] = socket.reads

  override def setOption[A](key: SocketOption.Key[A], value: A): IO[Unit] = socket.setOption(key, value)

  override def supportedOptions: IO[Set[SocketOption.Key[?]]] = socket.supportedOptions

  override def write(bytes: Chunk[Byte]): IO[Unit] = beforeWrite >> socket.write(bytes)

  override def writes: Pipe[IO, Byte, Nothing] = _.chunks.foreach(write)

  @deprecated("Not used, but has to be implemented", "6.0.0")
  override def isOpen: IO[Boolean] = socket.isOpen

  @deprecated("Not used, but has to be implemented", "6.0.0")
  override def localAddress: IO[SocketAddress[IpAddress]] = socket.localAddress

  @deprecated("Not used, but has to be implemented", "6.0.0")
  override def remoteAddress: IO[SocketAddress[IpAddress]] = socket.remoteAddress
}
