import Anthropic, { APIConnectionError, APIUserAbortError } from '@anthropic-ai/sdk';
import { MessageStream, type MessageFragment } from '@anthropic-ai/sdk/lib/MessageStream';
import {
  Message,
  MessageDeltaUsage,
  MessageStreamEvent,
  RawMessageDeltaEvent,
  TextBlock,
} from '@anthropic-ai/sdk/resources/messages';
import * as partialJsonParser from '@anthropic-ai/sdk/_vendor/partial-json-parser/parser';
import { mockFetch } from '../lib/mock-fetch';
import { loadFixture, parseSSEFixture } from '../lib/sse-helpers';

// Wrap the real `partialParse` in a `vi.fn` so tests can count calls.
vi.mock('@anthropic-ai/sdk/_vendor/partial-json-parser/parser', async () => {
  const actual = await vi.importActual<typeof import('@anthropic-ai/sdk/_vendor/partial-json-parser/parser')>(
    '@anthropic-ai/sdk/_vendor/partial-json-parser/parser',
  );
  return { ...actual, partialParse: vi.fn(actual.partialParse) };
});

// tripwire: a new RawMessageDeltaEvent field must be handled in MessageStream#accumulateMessage,
// then listed here (missing key -> required-property error, extra key -> excess-property error);
// enforced at compile time by tsc via ./scripts/lint, not by the test runner
const _accumulatedDeltaEventKeys: Record<keyof RawMessageDeltaEvent, true> = {
  type: true,
  delta: true,
  usage: true,
};
const _accumulatedDeltaKeys: Record<keyof RawMessageDeltaEvent.Delta, true> = {
  container: true,
  stop_details: true,
  stop_reason: true,
  stop_sequence: true,
};
const _accumulatedDeltaUsageKeys: Record<keyof MessageDeltaUsage, true> = {
  cache_creation_input_tokens: true,
  cache_read_input_tokens: true,
  input_tokens: true,
  output_tokens: true,
  output_tokens_details: true,
  server_tool_use: true,
};
void _accumulatedDeltaEventKeys;
void _accumulatedDeltaKeys;
void _accumulatedDeltaUsageKeys;

function assertNever(x: never): never {
  throw new Error(`unreachable: ${x}`);
}

const EXPECTED_BASIC_MESSAGE = {
  id: 'msg_4QpJur2dWWDjF6C758FbBw5vm12BaVipnK',
  model: 'claude-opus-4-8',
  role: 'assistant',
  stop_reason: 'end_turn',
  stop_sequence: null,
  type: 'message',
  content: [{ type: 'text', text: 'Hello there!' }],
  usage: { input_tokens: 11, output_tokens: 6 },
};

const EXPECTED_BASIC_EVENT_TYPES = [
  'message_start',
  'content_block_start',
  'content_block_delta',
  'content_block_delta',
  'content_block_delta',
  'content_block_stop',
  'message_delta',
  'message_stop',
];

const EXPECTED_TOOL_USE_MESSAGE = {
  id: 'msg_019Q1hrJbZG26Fb9BQhrkHEr',
  model: 'claude-opus-4-8',
  role: 'assistant',
  stop_reason: 'tool_use',
  stop_sequence: null,
  type: 'message',
  content: [
    { type: 'text', text: "I'll check the current weather in Paris for you." },
    {
      type: 'tool_use',
      id: 'toolu_01NRLabsLyVHZPKxbKvkfSMn',
      name: 'get_weather',
      input: { location: 'Paris' },
    },
  ],
  usage: {
    input_tokens: 377,
    output_tokens: 65,
    cache_creation_input_tokens: 0,
    cache_read_input_tokens: 0,
    service_tier: 'standard',
  },
};

const EXPECTED_TOOL_USE_EVENT_TYPES = [
  'message_start',
  'content_block_start',
  'content_block_delta',
  'content_block_delta',
  'content_block_stop',
  'content_block_start',
  'content_block_delta',
  'content_block_delta',
  'content_block_delta',
  'content_block_delta',
  'content_block_delta',
  'content_block_stop',
  'message_delta',
  'message_stop',
];

const UNKNOWN_EVENT = { type: 'future_event', usage: { output_tokens: 1 } };

function assertBasicResponse(events: MessageStreamEvent[], message: Message) {
  expect(events.map((e) => e.type)).toEqual(EXPECTED_BASIC_EVENT_TYPES);
  expect(message).toMatchObject(EXPECTED_BASIC_MESSAGE);
}

function assertToolUseResponse(events: MessageStreamEvent[], message: Message) {
  expect(events.map((e) => e.type)).toEqual(EXPECTED_TOOL_USE_EVENT_TYPES);
  expect(message).toMatchObject(EXPECTED_TOOL_USE_MESSAGE);
}

describe('MessageStream class', () => {
  it('aborts on break', async () => {
    const { fetch, handleStreamEvents } = mockFetch();

    const anthropic = new Anthropic({ apiKey: '...', fetch });

    const fixtureContent = loadFixture('basic_response.txt');
    const streamEvents = await parseSSEFixture(fixtureContent);
    handleStreamEvents(streamEvents);

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'Say hello there!' }],
    });

    for await (const event of stream) {
      if (
        event.type === 'content_block_delta' &&
        event.delta.type == 'text_delta' &&
        event.delta.text.includes('He')
      ) {
        break;
      }
    }

    await expect(async () => stream.done()).rejects.toThrow(APIUserAbortError);

    expect(stream.aborted).toBe(true);
  });

  it('handles network errors', async () => {
    const { fetch, handleRequest } = mockFetch();

    const anthropic = new Anthropic({ apiKey: '...', fetch });

    const stream = anthropic.messages.stream(
      {
        max_tokens: 1024,
        model: 'claude-sonnet-5-5',
        messages: [{ role: 'user', content: 'Say hello there!' }],
      },
      { maxRetries: 0 },
    );

    handleRequest(async () => {
      throw new Error('mock request error');
    });

    async function runStream() {
      await stream.done();
    }

    await expect(runStream).rejects.toThrow(APIConnectionError);
  });

  it('handles network errors on async iterator', async () => {
    const { fetch, handleRequest } = mockFetch();

    const anthropic = new Anthropic({ apiKey: '...', fetch });

    const stream = anthropic.messages.stream(
      {
        max_tokens: 1024,
        model: 'claude-sonnet-5-5',
        messages: [{ role: 'user', content: 'Say hello there!' }],
      },
      { maxRetries: 0 },
    );

    handleRequest(async () => {
      throw new Error('mock request error');
    });

    async function runStream() {
      for await (const event of stream) {
        if (
          event.type === 'content_block_delta' &&
          event.delta.type === 'text_delta' &&
          event.delta.text.includes('He')
        ) {
          break;
        }
      }
    }

    await expect(runStream).rejects.toThrow(APIConnectionError);
  });

  it('handles basic response fixture', async () => {
    const { fetch, handleStreamEvents } = mockFetch();

    const anthropic = new Anthropic({ apiKey: '...', fetch });

    const fixtureContent = loadFixture('basic_response.txt');
    const streamEvents = await parseSSEFixture(fixtureContent);
    handleStreamEvents(streamEvents);

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'Say hello there!' }],
    });

    const events: MessageStreamEvent[] = [];
    for await (const event of stream) {
      events.push(event);
    }

    await stream.done();
    const finalMessage = await stream.finalMessage();
    const finalText = await stream.finalText();

    assertBasicResponse(events, finalMessage);
    expect(finalText).toBe('Hello there!');
  });

  it('passes unknown events through with the current snapshot', async () => {
    const [messageStart, ...rest] = await parseSSEFixture(loadFixture('basic_response.txt'));
    const early = [UNKNOWN_EVENT, { type: 'content_block_stop', index: 0 }];
    const lines = [...early, messageStart, UNKNOWN_EVENT, ...rest, UNKNOWN_EVENT].map((event) =>
      JSON.stringify(event),
    );

    const stream = MessageStream.fromReadableStream(new Response(lines.join('\n')).body!);

    const events: MessageStreamEvent[] = [];
    const snapshotIDs: string[] = [];
    stream.on('streamEvent', (event, snapshot) => {
      events.push(event);
      snapshotIDs.push(snapshot?.id);
    });
    const afterMessageStart: MessageStreamEvent[] = [];
    const loopEnded = new Promise<void>((resolve) =>
      stream.once('streamEvent', async () => {
        for await (const event of stream) {
          afterMessageStart.push(event);
        }
        resolve();
      }),
    );
    const iterated: MessageStreamEvent[] = [];
    for await (const event of MessageStream.fromReadableStream(stream.toReadableStream())) {
      iterated.push(event);
    }

    expect(await stream.finalMessage()).toMatchObject(EXPECTED_BASIC_MESSAGE);
    expect(iterated.slice(0, early.length)).toEqual(early);
    expect(iterated.slice(early.length).map((e) => e.type)).toEqual(events.map((e) => e.type));
    await loopEnded;
    expect(afterMessageStart).toEqual(events.slice(1));
    expect(snapshotIDs).toEqual(events.map(() => EXPECTED_BASIC_MESSAGE.id));
    expect(events.map((e) => e.type)).toEqual([
      'message_start',
      UNKNOWN_EVENT.type,
      ...EXPECTED_BASIC_EVENT_TYPES.slice(1),
      UNKNOWN_EVENT.type,
    ]);
  });

  it('handles tool use response fixture', async () => {
    const { fetch, handleStreamEvents } = mockFetch();

    const anthropic = new Anthropic({ apiKey: '...', fetch });

    const fixtureContent = loadFixture('tool_use_response.txt');
    const streamEvents = await parseSSEFixture(fixtureContent);
    handleStreamEvents(streamEvents);

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'What is the weather in Paris?' }],
    });

    const events: MessageStreamEvent[] = [];
    for await (const event of stream) {
      events.push(event);
    }

    await stream.done();
    const finalMessage = await stream.finalMessage();
    const finalText = await stream.finalText();

    assertToolUseResponse(events, finalMessage);
    expect(finalText).toBe("I'll check the current weather in Paris for you.");
  });

  it('parses tool input lazily — once per block, not per delta', async () => {
    const partialParse = vi.mocked(partialJsonParser.partialParse);
    partialParse.mockClear();
    const { fetch, handleStreamEvents } = mockFetch();
    const anthropic = new Anthropic({ apiKey: '...', fetch });

    handleStreamEvents(await parseSSEFixture(loadFixture('tool_use_response.txt')));

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'What is the weather in Paris?' }],
    });

    const finalMessage = await stream.finalMessage();

    expect(finalMessage.content[1]).toEqual({
      type: 'tool_use',
      id: 'toolu_01NRLabsLyVHZPKxbKvkfSMn',
      name: 'get_weather',
      input: { location: 'Paris' },
    });
    // `.input` is a plain data property on the finished block, not a getter.
    expect(Object.getOwnPropertyDescriptor(finalMessage.content[1], 'input')?.get).toBeUndefined();
    // Fixture has five input_json_delta events; only the content_block_stop parse runs.
    expect(partialParse).toHaveBeenCalledTimes(1);
  });

  it('still emits per-delta inputJson snapshots when subscribed', async () => {
    const partialParse = vi.mocked(partialJsonParser.partialParse);
    partialParse.mockClear();
    const { fetch, handleStreamEvents } = mockFetch();
    const anthropic = new Anthropic({ apiKey: '...', fetch });

    handleStreamEvents(await parseSSEFixture(loadFixture('tool_use_response.txt')));

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'What is the weather in Paris?' }],
    });

    const snapshots: unknown[] = [];
    stream.on('inputJson', (_delta, snapshot) => snapshots.push(snapshot));

    await stream.finalMessage();

    expect(snapshots).toHaveLength(5);
    expect(snapshots).toMatchInlineSnapshot(`
[
  {},
  {},
  {},
  {},
  {
    "location": "Paris",
  },
]
`);
    expect(snapshots.at(-1)).toEqual({ location: 'Paris' });
    // Four non-empty deltas parsed; the final block's cached getter is reused
    // at content_block_stop, so no extra parse there.
    expect(partialParse).toHaveBeenCalledTimes(4);
  });

  it('applies every message_delta field onto the accumulated message', async () => {
    const { fetch, handleStreamEvents } = mockFetch();
    const anthropic = new Anthropic({ apiKey: '...', fetch });

    handleStreamEvents([
      {
        type: 'message_start',
        message: {
          id: 'msg_delta_01',
          type: 'message',
          role: 'assistant',
          content: [],
          model: 'claude-opus-4-8',
          stop_reason: null,
          stop_sequence: null,
          container: null,
          usage: {
            input_tokens: 10,
            output_tokens: 1,
            cache_creation_input_tokens: 2,
            cache_read_input_tokens: 3,
            cache_creation: { ephemeral_5m_input_tokens: 2, ephemeral_1h_input_tokens: 0 },
            service_tier: 'standard',
          },
        },
      },
      { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
      { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Done.' } },
      { type: 'content_block_stop', index: 0 },
      {
        type: 'message_delta',
        delta: {
          stop_reason: 'end_turn',
          stop_sequence: null,
          stop_details: null,
          container: { id: 'container_01', expires_at: '2026-01-01T00:00:00Z' },
        },
        usage: {
          input_tokens: 42,
          output_tokens: 99,
          cache_creation_input_tokens: 7,
          cache_read_input_tokens: 8,
          server_tool_use: { web_search_requests: 1, web_fetch_requests: 2 },
          output_tokens_details: { thinking_tokens: 30 },
        },
      },
      { type: 'message_stop' },
    ]);

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'Run some code.' }],
    });

    const finalMessage = await stream.finalMessage();

    expect(finalMessage.container).toEqual({ id: 'container_01', expires_at: '2026-01-01T00:00:00Z' });
    expect(finalMessage.usage).toMatchObject({
      input_tokens: 42,
      output_tokens: 99,
      cache_creation_input_tokens: 7,
      cache_read_input_tokens: 8,
      server_tool_use: { web_search_requests: 1, web_fetch_requests: 2 },
      output_tokens_details: { thinking_tokens: 30 },
      // never re-sent on message_delta
      cache_creation: { ephemeral_5m_input_tokens: 2, ephemeral_1h_input_tokens: 0 },
      service_tier: 'standard',
    });
  });

  it('keeps message_start usage when message_delta omits the optional keys', async () => {
    const { fetch, handleStreamEvents } = mockFetch();
    const anthropic = new Anthropic({ apiKey: '...', fetch });

    handleStreamEvents([
      {
        type: 'message_start',
        message: {
          id: 'msg_delta_02',
          type: 'message',
          role: 'assistant',
          content: [],
          model: 'claude-opus-4-8',
          stop_reason: null,
          stop_sequence: null,
          container: null,
          usage: {
            input_tokens: 10,
            output_tokens: 1,
            cache_creation_input_tokens: 2,
            cache_read_input_tokens: 3,
            cache_creation: { ephemeral_5m_input_tokens: 2, ephemeral_1h_input_tokens: 0 },
            service_tier: 'standard',
          },
        },
      },
      { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
      { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Hi.' } },
      { type: 'content_block_stop', index: 0 },
      {
        type: 'message_delta',
        delta: { stop_reason: 'end_turn', stop_sequence: null },
        usage: { output_tokens: 12 },
      },
      { type: 'message_stop' },
    ]);

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'Say hi.' }],
    });

    const finalMessage = await stream.finalMessage();

    expect(finalMessage.usage).toMatchObject({
      input_tokens: 10,
      output_tokens: 12,
      cache_creation_input_tokens: 2,
      cache_read_input_tokens: 3,
      cache_creation: { ephemeral_5m_input_tokens: 2, ephemeral_1h_input_tokens: 0 },
      service_tier: 'standard',
    });
    expect(finalMessage.container).toBeNull();
  });

  it('exposes request_id and workspace_id from response headers', async () => {
    const { fetch, handleRequest } = mockFetch();
    const anthropic = new Anthropic({ apiKey: '...', fetch });

    handleRequest(
      async () =>
        new Response(loadFixture('basic_response.txt'), {
          headers: {
            'content-type': 'text/event-stream',
            'request-id': 'req_xxx',
            'anthropic-workspace-id': 'wrkspc_xxx',
          },
        }),
    );

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: 'Say hello there!' }],
    });

    const { request_id, workspace_id } = await stream.withResponse();
    expect(request_id).toBe('req_xxx');
    expect(workspace_id).toBe('wrkspc_xxx');
    expect(stream.request_id).toBe('req_xxx');
    expect(stream.workspace_id).toBe('wrkspc_xxx');
    await stream.done();
  });

  it('does not throw unhandled rejection with withResponse()', async () => {
    const { fetch, handleRequest } = mockFetch();
    const anthropic = new Anthropic({
      apiKey: 'test-key',
      fetch,
      defaultHeaders: {
        'anthropic-beta': 'fine-grained-tool-streaming-2025-05-14',
      },
    });
    const stream = anthropic.messages
      .stream(
        {
          max_tokens: 1024,
          model: 'claude-opus-4-8',
          messages: [{ role: 'user', content: 'Say hello there!' }],
        },
        { maxRetries: 0 },
      )
      .withResponse();

    handleRequest(async () => {
      throw new Error('mock request error');
    });
    await expect(stream).rejects.toThrow(APIConnectionError);
  });
});

describe('MessageStream 断流续接 (stream break and resume)', () => {
  const encoder = new TextEncoder();

  function newlineJsonBody(events: MessageStreamEvent[]): string {
    return events.map((event) => JSON.stringify(event)).join('\n');
  }

  function newlineJsonStream(events: MessageStreamEvent[], failure?: Error): ReadableStream<Uint8Array> {
    const chunks = events.map((event) => encoder.encode(`${JSON.stringify(event)}\n`));
    let index = 0;
    return new ReadableStream<Uint8Array>({
      pull(controller) {
        if (index < chunks.length) {
          controller.enqueue(chunks[index]!);
          index += 1;
        } else if (failure) {
          controller.error(failure);
        } else {
          controller.close();
        }
      },
    });
  }

  function textTurnEvents(options: {
    id: string;
    texts: string[];
    complete?: boolean;
  }): MessageStreamEvent[] {
    const message: Message = {
      id: options.id,
      container: null,
      content: [],
      diagnostics: { cache_miss_reason: null },
      model: 'claude-opus-4-8',
      role: 'assistant',
      stop_details: null,
      stop_reason: null,
      stop_sequence: null,
      type: 'message',
      usage: {
        cache_creation: null,
        cache_creation_input_tokens: null,
        cache_read_input_tokens: null,
        inference_geo: null,
        input_tokens: 10,
        output_tokens: options.texts.join('').length,
        output_tokens_details: null,
        server_tool_use: null,
        service_tier: 'standard',
        speed: null,
      },
    };

    const events: MessageStreamEvent[] = [
      { type: 'message_start', message },
      {
        type: 'content_block_start',
        index: 0,
        content_block: { type: 'text', text: '', citations: null },
      },
      ...options.texts.map(
        (text): MessageStreamEvent => ({
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'text_delta', text },
        }),
      ),
      { type: 'content_block_stop', index: 0 },
    ];

    if (options.complete) {
      events.push({
        type: 'message_delta',
        delta: {
          stop_reason: 'end_turn',
          stop_sequence: null,
          container: null,
          stop_details: null,
        },
        usage: {
          cache_creation_input_tokens: null,
          cache_read_input_tokens: null,
          input_tokens: null,
          output_tokens: options.texts.join('').length,
          output_tokens_details: null,
          server_tool_use: null,
        },
      });
      events.push({ type: 'message_stop' });
    }

    return events;
  }

  function fragmentText(fragment: MessageFragment | undefined): string {
    const block = fragment?.content[0];
    return block && block.type === 'text' ? block.text : '';
  }

  function messageText(message: Message | undefined): string {
    const block = message?.content[0];
    return block && block.type === 'text' ? block.text : '';
  }

  it('saves the current half-reply as a growing shared readonly fragment across break and resume', async () => {
    // 第一轮：试衣间语音追问，地铁隧道里连接被重置，只收到半句。
    const brokenTexts = ['这件', '卡其色', '风衣', '很'];
    const brokenEvents = textTurnEvents({ id: 'msg_mall_break_01', texts: brokenTexts });

    const cumulativeTextSnapshots: string[] = [];
    const frontendSnapshots: Message[] = [];
    const archiveSnapshots: Message[] = [];
    const stream = MessageStream.fromReadableStream(
      newlineJsonStream(brokenEvents, new Error('connection reset in the subway tunnel')),
    );
    stream.on('text', (_delta, textSnapshot) => cumulativeTextSnapshots.push(textSnapshot));
    // 前端渲染层与存档层各自挂在同一个 streamEvent 快照上（共用一份快照）。
    stream.on('streamEvent', (_event, snapshot) => frontendSnapshots.push(snapshot));
    stream.on('streamEvent', (_event, snapshot) => archiveSnapshots.push(snapshot));
    stream.on('error', () => {});

    await expect(stream.done()).rejects.toThrow('connection reset in the subway tunnel');

    // 随数据长：累积文本随每个 delta 增长，每个半句只折叠一次，没有重头再扫造成的重复。
    expect(cumulativeTextSnapshots).toEqual(['这件', '这件卡其色', '这件卡其色风衣', '这件卡其色风衣很']);
    expect(cumulativeTextSnapshots.map((text) => text.length)).toEqual([2, 5, 7, 8]);
    expect(fragmentText(stream.fragment)).toBe('这件卡其色风衣很');
    expect(fragmentText(stream.fragment)).toHaveLength(
      brokenTexts.reduce((total, text) => total + text.length, 0),
    );

    // 共用快照：两个消费方在流式期间拿到同一活快照，断流后读到同一份冻结残篇。
    expect(frontendSnapshots.length).toBeGreaterThan(0);
    expect(frontendSnapshots.at(-1)).toBe(archiveSnapshots.at(-1));
    expect(fragmentText(stream.fragment)).toBe(messageText(frontendSnapshots.at(-1)));

    const frontendFragment = stream.fragment;
    const archiveFragment = stream.fragment;
    expect(frontendFragment).toBe(archiveFragment);
    expect(Object.isFrozen(stream.fragment)).toBe(true);
    expect(Object.isFrozen(stream.fragment?.content)).toBe(true);
    expect(Object.isFrozen(stream.fragment?.content[0])).toBe(true);

    // 只读：外部改写被冻结对象拒绝，共享残篇内容不变。
    const mutateSucceeded = Reflect.set(
      (stream.fragment as unknown as { content: Array<{ text: string }> }).content[0]!,
      'text',
      '被改写',
    );
    expect(mutateSucceeded).toBe(false);
    expect(fragmentText(stream.fragment)).toBe('这件卡其色风衣很');

    // 另一个进程经序列化拿到的是断流时刷出的这一版，而不是断开前的空版/旧版。
    const archivedCopy = JSON.parse(JSON.stringify(stream.fragment)) as Message;
    expect((archivedCopy.content[0] as TextBlock).text).toBe('这件卡其色风衣很');
    expect((archivedCopy.content[0] as TextBlock).text).not.toContain('这件这件');

    // 残篇是当前累积副本的分离快照，不是活的内部快照本身。
    expect(stream.fragment).not.toBe(stream.currentMessage);

    // 续接：新的一轮重新请求，模型从头完整作答（前缀与上一轮半句重叠）。
    const resumedTexts = ['这件', '卡其色', '风衣', '非常', '适合', '您'];
    const resumedEvents = textTurnEvents({ id: 'msg_mall_resume_02', texts: resumedTexts, complete: true });
    const resumed = MessageStream.fromReadableStream(new Response(newlineJsonBody(resumedEvents)).body!);
    const resumedTextSnapshots: string[] = [];
    resumed.on('text', (_delta, textSnapshot) => resumedTextSnapshots.push(textSnapshot));

    expect(resumed.fragment).toBeUndefined();
    const finalMessage = await resumed.finalMessage();

    // 收尾成功的轮次不再返回残篇；新一轮副本已重置，delta 各计一次。
    expect(resumed.fragment).toBeUndefined();
    expect(finalMessage.id).toBe('msg_mall_resume_02');
    expect(resumedTextSnapshots).toEqual([
      '这件',
      '这件卡其色',
      '这件卡其色风衣',
      '这件卡其色风衣非常',
      '这件卡其色风衣非常适合',
      '这件卡其色风衣非常适合您',
    ]);
    expect(await resumed.finalText()).toBe('这件卡其色风衣非常适合您');

    // 上一轮已展示的半句保存在旧残篇里，不被新一轮重扫或重复计入。
    expect(fragmentText(stream.fragment)).toBe('这件卡其色风衣很');
    expect(JSON.parse(JSON.stringify(stream.fragment))).toEqual(archivedCopy);
  });

  it('flushes the fragment when the transport closes early without message_stop', async () => {
    const events = textTurnEvents({ id: 'msg_mall_eof_03', texts: ['试', '衣', '间'] });
    const stream = MessageStream.fromReadableStream(new Response(newlineJsonBody(events)).body!);

    // 对端提前关闭、SSE 读取正常 EOF：整轮流式结束，但没有收尾的完整消息。
    await stream.done();

    expect(stream.receivedMessages).toHaveLength(0);
    expect(fragmentText(stream.fragment)).toBe('试衣间');
    expect(Object.isFrozen(stream.fragment)).toBe(true);
    await expect(stream.finalMessage()).rejects.toThrow('stream ended without producing a Message');
  });

  it('captures the displayed prefix when the consumer breaks and aborts the stream', async () => {
    const { fetch, handleStreamEvents } = mockFetch();
    const anthropic = new Anthropic({ apiKey: '...', fetch });

    handleStreamEvents(textTurnEvents({ id: 'msg_mall_abort_04', texts: ['导购', '建议', '您试', '穿'] }));

    const stream = anthropic.messages.stream({
      max_tokens: 1024,
      model: 'claude-opus-4-8',
      messages: [{ role: 'user', content: '帮我挑一件适合试衣间的风衣' }],
    });

    for await (const event of stream) {
      if (
        event.type === 'content_block_delta' &&
        event.delta.type === 'text_delta' &&
        event.delta.text === '导购'
      ) {
        break;
      }
    }

    await expect(stream.done()).rejects.toThrow(APIUserAbortError);
    expect(stream.aborted).toBe(true);

    const captured = fragmentText(stream.fragment);
    expect(['导购', '导购建议', '导购建议您试', '导购建议您试穿']).toContain(captured);
    expect(captured).not.toContain('导购导购');
    expect(Object.isFrozen(stream.fragment)).toBe(true);
  });
});
