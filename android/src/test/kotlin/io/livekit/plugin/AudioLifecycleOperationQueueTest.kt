/*
 * Copyright 2026 LiveKit, Inc.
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

package io.livekit.plugin

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNull

class AudioLifecycleOperationQueueTest {
  @Test
  fun `completion waits until queued operation finishes`() {
    val tasks = mutableListOf<Runnable>()
    val events = mutableListOf<String>()
    val queue = AudioLifecycleOperationQueue { task -> tasks.add(task) }

    queue.submit(
      operation = { events.add("operation") },
      completion = { error ->
        assertNull(error)
        events.add("completion")
      },
    )

    assertEquals(emptyList(), events)
    tasks.single().run()
    assertEquals(listOf("operation", "completion"), events)
  }

  @Test
  fun `queued operations and completions preserve submission order`() {
    val tasks = mutableListOf<Runnable>()
    val events = mutableListOf<String>()
    val queue = AudioLifecycleOperationQueue { task -> tasks.add(task) }

    queue.submit({ events.add("start") }) { events.add("start-complete") }
    queue.submit({ events.add("stop") }) { events.add("stop-complete") }

    tasks.forEach(Runnable::run)
    assertEquals(listOf("start", "start-complete", "stop", "stop-complete"), events)
  }

  @Test
  fun `operation failure reaches completion`() {
    val tasks = mutableListOf<Runnable>()
    var failure: Throwable? = null
    val queue = AudioLifecycleOperationQueue { task -> tasks.add(task) }

    queue.submit(
      operation = { throw IllegalStateException("failed") },
      completion = { failure = it },
    )

    tasks.single().run()
    assertIs<IllegalStateException>(failure)
    assertEquals("failed", failure?.message)
  }

  @Test
  fun `rejected operation fails synchronously`() {
    val queue = AudioLifecycleOperationQueue { false }
    var failure: Throwable? = null

    queue.submit(operation = {}, completion = { failure = it })

    assertIs<IllegalStateException>(failure)
  }
}
