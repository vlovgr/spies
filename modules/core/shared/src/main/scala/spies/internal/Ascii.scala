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

import fs2.Chunk
import java.nio.charset.StandardCharsets
import java.util.Arrays
import scodec.bits.ByteVector

/**
  * Requests and replies of the ASCII protocol.
  */
private[spies] object Ascii {
  sealed abstract class Request

  object Request {

    /**
      * A request which is sent as it is, and has a single reply.
      */
    final class Command(
      val bytes: ByteVector,
      replies: Set[Reply]
    ) extends Request {
      def isStore: Boolean =
        replies.contains(Reply.Stored)

      def accepts(reply: Reply): Boolean =
        reply.isInstanceOf[Reply.Error] || replies.contains(reply)
    }

    /**
      * A request for the value of a key.
      *
      * Several of these can be sent together, like `get key1 key2`, which is much
      * faster than sending them separately. The reply contains the values of keys
      * which exist, and then [[Reply.End]].
      */
    final class Get(val name: Array[Byte], val key: Array[Byte]) extends Request {

      /**
        * Whether this was the last key of those sent together.
        */
      @volatile var isLast: Boolean = false

      /**
        * Whether the value has been received.
        */
      var isReceived: Boolean = false
    }
  }

  sealed abstract class Reply

  object Reply {
    case object Deleted extends Reply
    case object End extends Reply
    case object Exists extends Reply
    case object NotFound extends Reply
    case object NotStored extends Reply
    case object Stored extends Reply
    case object Touched extends Reply

    /**
      * An error sent by the node.
      */
    final case class Error(message: String) extends Reply {
      def isServerError: Boolean =
        message.startsWith("SERVER_ERROR")
    }

    /**
      * Used when there was no reply, or it couldn't be used.
      */
    final case class Failure(message: String, cause: Option[Throwable]) extends Reply

    /**
      * Used when more bytes are needed.
      */
    case object Incomplete extends Reply

    /**
      * Used when a value was skipped because of the size.
      */
    final case class TooLarge(key: Array[Byte], size: Long) extends Reply

    /**
      * Used when the bytes are not a known reply.
      */
    case object Unexpected extends Reply

    final case class Value(
      key: Array[Byte],
      flags: Int,
      casId: Long,
      bytes: ByteVector
    ) extends Reply
  }

  def add(
    key: Array[Byte],
    flags: Int,
    expiryTime: Int,
    value: ByteVector
  ): Request =
    store("add", key, flags, expiryTime, value, None)

  /**
    * Returns the request which has to be sent first for nodes requiring
    * authentication. The key can be anything, since it's never stored.
    */
  def auth(username: String, password: String): Request.Command =
    set(
      key = bytes("auth"),
      flags = 0,
      expiryTime = 0,
      value = ByteVector.view(s"$username $password".getBytes(StandardCharsets.UTF_8))
    )

  def cas(
    key: Array[Byte],
    flags: Int,
    expiryTime: Int,
    value: ByteVector,
    casId: Long
  ): Request =
    store("cas", key, flags, expiryTime, value, Some(casId))

  def delete(key: Array[Byte]): Request =
    new Request.Command(new Line("delete", key, 0).end(), deleteReplies)

  def get(key: Array[Byte]): Request =
    new Request.Get(getName, key)

  /**
    * Returns the request for the configuration of an Amazon ElastiCache cluster.
    */
  def getConfiguration: Request =
    new Request.Get(getConfigurationName, bytes("cluster"))

  def gets(key: Array[Byte]): Request =
    new Request.Get(getsName, key)

  def set(
    key: Array[Byte],
    flags: Int,
    expiryTime: Int,
    value: ByteVector
  ): Request.Command =
    store("set", key, flags, expiryTime, value, None)

  def touch(key: Array[Byte], expiryTime: Int): Request =
    new Request.Command(
      new Line("touch", key, 11).number(expiryTime.toLong).end(),
      touchReplies
    )

  /**
    * Returns the bytes of the key, or an error if it's not allowed.
    *
    * It's important that keys can't contain spaces or line breaks,
    * since other requests could otherwise be included in the key.
    */
  def encodeKey(key: String): Either[String, Array[Byte]] = {
    val bytes = key.getBytes(StandardCharsets.UTF_8)

    if (bytes.length == 0)
      Left("the key is empty")
    else if (bytes.length > 250)
      Left(s"the key is ${bytes.length} bytes, and the maximum is 250 bytes")
    else {
      var i = 0
      while (i < bytes.length && !isDelimiter(bytes(i)))
        i += 1

      if (i == bytes.length) Right(bytes)
      else Left("the key contains a space, line break, or null character")
    }
  }

  private def isDelimiter(byte: Byte): Boolean =
    byte == ' ' || byte == '\r' || byte == '\n' || byte == 0

  private def store(
    name: String,
    key: Array[Byte],
    flags: Int,
    expiryTime: Int,
    value: ByteVector,
    casId: Option[Long]
  ): Request.Command = {
    // Small values are copied, so that there is only a single array to send
    val copied = if (value.length <= 8192L) value.length.toInt + 2 else 0
    val line = new Line(name, key, 54 + copied)
      .number(flags.toLong & 0xffffffffL)
      .number(expiryTime.toLong)
      .number(value.length)

    casId.foreach(line.number)

    val request =
      if (copied > 0) {
        line.end()
        line.value(value)
        line.end()
      } else line.end() ++ value ++ lineEnd

    new Request.Command(request, storeReplies)
  }

  private val getConfigurationName: Array[Byte] = bytes("config get")

  private val getName: Array[Byte] = bytes("get")

  private val getsName: Array[Byte] = bytes("gets")

  private val lineEnd: ByteVector = ByteVector.view(bytes("\r\n"))

  private val deleteReplies: Set[Reply] =
    Set(Reply.Deleted, Reply.NotFound)

  private val storeReplies: Set[Reply] =
    Set(Reply.Exists, Reply.NotFound, Reply.NotStored, Reply.Stored)

  private val touchReplies: Set[Reply] =
    Set(Reply.NotFound, Reply.Touched)

  private def bytes(string: String): Array[Byte] =
    string.getBytes(StandardCharsets.US_ASCII)

  /**
    * Builds a request, starting with the name and key.
    */
  private final class Line(
    name: String,
    key: Array[Byte],
    extra: Int
  ) {
    private val bytes = new Array[Byte](name.length + 1 + key.length + extra + 2)
    private var size = 0

    while (size < name.length) {
      bytes(size) = name.charAt(size).toByte
      size += 1
    }

    bytes(size) = ' '
    System.arraycopy(key, 0, bytes, size + 1, key.length)
    size += 1 + key.length

    /**
      * Adds a space followed by the number, which is treated as unsigned.
      */
    def number(value: Long): Line = {
      bytes(size) = ' '
      size += 1

      if (value < 0) {
        val digits = Ascii.bytes(java.lang.Long.toUnsignedString(value))
        System.arraycopy(digits, 0, bytes, size, digits.length)
        size += digits.length
      } else {
        var end = size + 1
        var rest = value / 10
        while (rest > 0) {
          end += 1
          rest /= 10
        }

        var i = end - 1
        rest = value
        while (i >= size) {
          bytes(i) = ('0' + rest % 10).toByte
          i -= 1
          rest /= 10
        }

        size = end
      }

      this
    }

    def value(value: ByteVector): Unit = {
      value.copyToArray(bytes, size)
      size += value.length.toInt
    }

    /**
      * Adds a line break, and returns everything added so far.
      */
    def end(): ByteVector = {
      bytes(size) = '\r'
      bytes(size + 1) = '\n'
      size += 2
      ByteVector.view(bytes, 0, size)
    }
  }

  /**
    * The maximum length of lines, including the line break.
    *
    * Longer lines need a separate buffer in memcached, and
    * ElastiCache Serverless doesn't accept more than 16 KB.
    */
  private val maxLineLength: Int = 2048

  /**
    * Encodes requests into pieces of a limited size.
    */
  final class Encoder(maxBytes: Int) {
    private val buffer = new Array[Byte](maxBytes)
    private var size = 0

    // The last request if more keys can be added to it
    private var get: Request.Get = null

    // Where the line with that request starts
    private var start = 0

    // The number of bytes added for a request which only partly fits
    private var added = 0

    /**
      * Returns `true` if the request was added. Otherwise there was not enough
      * room, and it has to be added again after getting the [[result]].
      */
    def add(request: Request): Boolean =
      request match {
        case command: Request.Command => addCommand(command)
        case get: Request.Get => addGet(get)
      }

    private def addCommand(command: Request.Command): Boolean = {
      endGet()
      val length = math.min(command.bytes.length.toInt - added, buffer.length - size)
      command.bytes.copyToArray(buffer, size, added.toLong, length)
      size += length
      added += length
      val done = added == command.bytes.length.toInt
      if (done) added = 0
      done
    }

    private def addGet(request: Request.Get): Boolean = {
      val length = 1 + request.key.length + 2
      if ((get ne null) && ((get.name ne request.name) || size + length - start > maxLineLength)) endGet()
      val name = if (get eq null) request.name else Array.emptyByteArray
      val fits = name.length + length <= buffer.length - size

      if (fits) {
        if (get eq null) start = size
        System.arraycopy(name, 0, buffer, size, name.length)
        size += name.length
        buffer(size) = ' '
        System.arraycopy(request.key, 0, buffer, size + 1, request.key.length)
        size += 1 + request.key.length
        get = request
      }

      fits
    }

    private def endGet(): Unit =
      if (get ne null) {
        get.isLast = true
        get = null
        buffer(size) = '\r'
        buffer(size + 1) = '\n'
        size += 2
      }

    /**
      * Returns the bytes added since the last time, which
      * are only valid until another request is added.
      */
    def result(): Chunk[Byte] = {
      endGet()
      val bytes = Chunk.array(buffer, 0, size)
      size = 0
      bytes
    }
  }

  /**
    * Decodes replies from received bytes, which can be split at any position.
    *
    * Values larger than the maximum are skipped, so that later replies can be decoded.
    *
    * @param maxCopySize the largest values to copy into a single array. Larger values
    *                    keep the received bytes, so that they are only copied once
    */
  final class Decoder(maxValueSize: Int, maxCopySize: Int) {
    private var bytes = Array.emptyByteArray
    private var position = 0
    private var limit = 0

    // The value being received, if any
    private var value: Decoder.PartialValue = null

    def append(chunk: Chunk[Byte]): Unit = {
      val received = chunk.toArraySlice
      val remaining = limit - position

      if (remaining == 0) {
        bytes = received.values
        position = received.offset
        limit = received.offset + received.length
      } else {
        // Values are not kept here, so what remains is always small
        val combined = new Array[Byte](remaining + received.length)
        System.arraycopy(bytes, position, combined, 0, remaining)
        System.arraycopy(received.values, received.offset, combined, remaining, received.length)
        bytes = combined
        position = 0
        limit = combined.length
      }
    }

    /**
      * The number of bytes left to receive for the current value, or 0 if there is none.
      */
    def missing: Long =
      if (value eq null) 0L
      else value.length - value.received + lineEnd.length - (limit - position)

    def next(): Reply =
      if (value ne null) nextValue()
      else {
        var end = position
        while (end < limit && bytes(end) != '\n')
          end += 1

        if (end < limit) {
          val start = position
          position = end + 1
          nextLine(start, end + 1)
        } else if (limit - position > maxLineLength) Reply.Unexpected
        else Reply.Incomplete
      }

    private def nextLine(start: Int, end: Int): Reply =
      if (startsWith(Decoder.value, start))
        nextHeader(start + Decoder.value.length, end)
      else {
        val words = Decoder.words
        var i = 0
        while (i < words.length && !(words(i).length == end - start && startsWith(words(i), start)))
          i += 1

        if (i < words.length)
          Decoder.replies(i)
        else if (startsWith(Decoder.config, start))
          nextHeader(start + Decoder.config.length, end)
        else if (Decoder.errors.exists(startsWith(_, start)))
          Reply.Error(new String(bytes, start, end - start, StandardCharsets.ISO_8859_1).trim)
        else Reply.Unexpected
      }

    /**
      * Starts receiving a value, given `<key> <flags> <length>[ <casId>]`.
      */
    private def nextHeader(start: Int, end: Int): Reply = {
      var keyEnd = start
      while (keyEnd < end && bytes(keyEnd) != ' ')
        keyEnd += 1

      var index = keyEnd
      var valid = true

      // The line break at the end is not a digit, so this doesn't go past it
      def number(): Long = {
        var number = 0L
        val first = index + 1
        valid = valid && index < end && bytes(index) == ' '
        if (valid) {
          index = first
          while (bytes(index) >= '0' && bytes(index) <= '9') {
            number = number * 10 + (bytes(index) - '0')
            index += 1
          }
          valid = index > first
        }
        number
      }

      val flags = number().toInt
      val length = number()
      val casId = if (valid && bytes(index) == ' ') number() else 0L

      if (valid && index == end - 2 && bytes(index) == '\r' && length >= 0L) {
        val key = Arrays.copyOfRange(bytes, start, keyEnd)
        value =
          if (length > maxValueSize) new Decoder.SkippedValue(key, length)
          else if (length > maxCopySize) new Decoder.LargeValue(key, flags, casId, length)
          else new Decoder.SmallValue(key, flags, casId, length)
        nextValue()
      } else Reply.Unexpected
    }

    private def nextValue(): Reply = {
      val value = this.value
      val size = math.min(value.length - value.received, (limit - position).toLong).toInt
      if (size > 0) {
        value.add(bytes, position, size)
        value.received += size
        position += size
      }

      if (value.received < value.length || limit - position < 2)
        Reply.Incomplete
      else if (bytes(position) == '\r' && bytes(position + 1) == '\n') {
        position += 2
        this.value = null
        value.reply
      } else Reply.Unexpected
    }

    private def startsWith(expected: Array[Byte], start: Int): Boolean =
      limit - start >= expected.length && {
        var i = 0
        while (i < expected.length && bytes(start + i) == expected(i))
          i += 1
        i == expected.length
      }
  }

  private object Decoder {

    /**
      * A value which is being received.
      */
    sealed abstract class PartialValue(val length: Long) {
      var received: Long = 0L

      def add(
        bytes: Array[Byte],
        offset: Int,
        size: Int
      ): Unit

      def reply: Reply
    }

    final class SmallValue(
      key: Array[Byte],
      flags: Int,
      casId: Long,
      length: Long
    ) extends PartialValue(length) {
      private val value = new Array[Byte](length.toInt)

      override def add(
        bytes: Array[Byte],
        offset: Int,
        size: Int
      ): Unit =
        System.arraycopy(bytes, offset, value, received.toInt, size)

      override def reply: Reply =
        Reply.Value(key, flags, casId, ByteVector.view(value))
    }

    final class LargeValue(
      key: Array[Byte],
      flags: Int,
      casId: Long,
      length: Long
    ) extends PartialValue(length) {
      private var value = ByteVector.empty

      override def add(
        bytes: Array[Byte],
        offset: Int,
        size: Int
      ): Unit = {
        // Avoids keeping a whole array in memory when only a small part of it is needed
        val copy = size < bytes.length / 2
        value = value ++ (
          if (copy) ByteVector.view(Arrays.copyOfRange(bytes, offset, offset + size))
          else ByteVector.view(bytes, offset, size)
        )
      }

      override def reply: Reply =
        Reply.Value(key, flags, casId, value)
    }

    final class SkippedValue(key: Array[Byte], length: Long) extends PartialValue(length) {
      override def add(
        bytes: Array[Byte],
        offset: Int,
        size: Int
      ): Unit =
        ()

      override def reply: Reply =
        Reply.TooLarge(key, length)
    }

    val config: Array[Byte] = Ascii.bytes("CONFIG ")

    val value: Array[Byte] = Ascii.bytes("VALUE ")

    val errors: List[Array[Byte]] =
      List("ERROR", "CLIENT_ERROR ", "SERVER_ERROR ").map(Ascii.bytes)

    private val lines: List[(String, Reply)] =
      List(
        "END" -> Reply.End,
        "STORED" -> Reply.Stored,
        "EXISTS" -> Reply.Exists,
        "NOT_FOUND" -> Reply.NotFound,
        "NOT_STORED" -> Reply.NotStored,
        "DELETED" -> Reply.Deleted,
        "TOUCHED" -> Reply.Touched
      )

    val replies: Array[Reply] = lines.map { case (_, reply) => reply }.toArray

    val words: Array[Array[Byte]] = lines.map { case (word, _) => Ascii.bytes(word + "\r\n") }.toArray
  }
}
