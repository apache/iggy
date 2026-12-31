// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Iggy.Configuration;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Factory;
using Apache.Iggy.IggyClient;

namespace Apache.Iggy.ConformanceAgent;

/// <summary>The entities and the tasks of one agent.</summary>
internal sealed class Agent
{
    private readonly Dictionary<string, Entity> _entities = [];
    private readonly Lock _gate = new();
    private readonly Dictionary<string, RunningTask> _tasks = [];
    private CancellationTokenSource _scope = new();

    /// <summary>The scope of the calls from now on, which the next reset cancels.</summary>
    internal CancellationToken CallScope()
    {
        lock (_gate)
        {
            return _scope.Token;
        }
    }

    /// <summary>Cancels every call in flight and opens a new scope for the calls after it.</summary>
    internal void CancelCalls()
    {
        CancellationTokenSource previous;
        lock (_gate)
        {
            previous = _scope;
            _scope = new CancellationTokenSource();
        }

        previous.Cancel();
    }

    internal async Task<Reply> HandleAsync(Request request, CancellationToken scope)
    {
        try
        {
            return request.Op switch
            {
                "create" when request.Kind == "client" => await CreateClientAsync(Name(request.Entity), request.Args,
                    scope),
                "create" => new Reply.Unsupported($"creating a {request.Kind} with create"),
                "call" => await AnswerCallAsync(Name(request.Entity), Name(request.Method), request.Args,
                    request.SaveAs, scope),
                "start" => Start(Name(request.Task), Name(request.Entity), Name(request.Method), request.Args, scope),
                "await" => await AwaitAsync(Name(request.Task)),
                "cancel" => Cancel(Name(request.Task)),
                "close" => await CloseAsync(Name(request.Entity)),
                "reset" => await ResetAsync(),
                _ => new Reply.Failure($"unknown op {request.Op}")
            };
        }
        catch (Exception error)
        {
            return new Reply.Failure($"{request.Op}: {error.Message}");
        }
    }

    /// <summary>Cancels every task and closes every entity.</summary>
    internal async Task<Reply> ResetAsync()
    {
        List<RunningTask> tasks;
        List<string> entities;
        lock (_gate)
        {
            tasks = [.. _tasks.Values];
            _tasks.Clear();
            // Readers and consumers read through their clients, so they close first.
            entities = [.. _entities.OrderBy(entity => entity.Value is ClientEntity).Select(entity => entity.Key)];
        }

        foreach (var task in tasks)
        {
            task.Cancellation.Cancel();
        }

        foreach (var entity in entities)
        {
            await CloseAsync(entity);
        }

        return Reply.Null;
    }

    /// <summary>
    ///     Registers an entity that a call of the scope made. A reset that canceled the scope does not close an entity
    ///     that comes after it, so the entity is closed here and does not reach the next test.
    /// </summary>
    internal async Task KeepAsync(string name, Entity entity, CancellationToken scope)
    {
        lock (_gate)
        {
            if (!scope.IsCancellationRequested)
            {
                _entities[name] = entity;
                return;
            }
        }

        await CloseAsync(name, entity);
        throw new OperationCanceledException("A reset canceled the call.", scope);
    }

    private async Task<Reply> CreateClientAsync(string name, JsonElement rawArgs, CancellationToken scope)
    {
        CreateClientArgs args;
        try
        {
            args = Arguments.Read<CreateClientArgs>(rawArgs);
        }
        catch (Exception error)
        {
            return new Reply.Failure($"create arguments: {error.Message}");
        }

        if (args.Transport != "tcp")
        {
            return new Reply.Unsupported($"the {args.Transport} transport");
        }

        var client = IggyClientFactory.CreateClient(new IggyClientConfigurator
        {
            BaseAddress = args.Address,
            Protocol = Protocol.Tcp,
            ClientRack = args.Rack
        });
        try
        {
            await client.ConnectAsync(scope);
            if (args.Login is { } login)
            {
                await client.LoginUserAsync(login.Username, login.Password, scope);
            }
        }
        catch (Exception error)
        {
            client.Dispose();
            return Reply.FromException(error);
        }

        await KeepAsync(name, new ClientEntity(client), scope);
        return Reply.Null;
    }

    private async Task<Reply> AnswerCallAsync(string name, string method, JsonElement args, string? saveAs,
        CancellationToken scope)
    {
        var polls = new Polls();
        var reply = await CallAsync(name, method, args, saveAs, polls, scope);
        polls.Keep();
        return reply;
    }

    private async Task<Reply> CallAsync(string name, string method, JsonElement args, string? saveAs, Polls polls,
        CancellationToken token)
    {
        Entity? entity;
        lock (_gate)
        {
            entity = _entities.GetValueOrDefault(name);
        }

        return entity switch
        {
            ClientEntity client => await Calls.CallAsync(this, client, method, args, saveAs, polls, token),
            ReaderEntity reader when method == "next" => await NextAsync(args, async () =>
                Canonical.Node(PolledMessagesResult.From(await reader.NextAsync(token)))),
            ConsumerEntity consumer when method == "next" => await NextAsync(args, async () =>
                await consumer.NextAsync(token) is { } received
                    ? Canonical.Node(ReceivedMessageResult.From(received))
                    : throw new InvalidOperationException("The consumer stream ended.")),
            null => new Reply.Failure($"no entity {name}"),
            _ => new Reply.Failure($"{method} is not a method of {name}")
        };
    }

    private static async Task<Reply> NextAsync(JsonElement args, Func<Task<JsonNode?>> next)
    {
        try
        {
            Arguments.Read<NoArgs>(args);
        }
        catch (Exception error)
        {
            return new Reply.Failure($"arguments: {error.Message}");
        }

        try
        {
            return new Reply.Result(await next());
        }
        catch (Exception error)
        {
            return Reply.FromException(error);
        }
    }

    private Reply Start(string task, string entity, string method, JsonElement args, CancellationToken scope)
    {
        var cancellation = CancellationTokenSource.CreateLinkedTokenSource(scope);
        var polls = new Polls();
        var answer = Task.Run(async () =>
        {
            var began = Stopwatch.GetTimestamp();
            var reply = await CallAsync(entity, method, args, null, polls, cancellation.Token);
            return (Reply)new Reply.Timed(reply, Stopwatch.GetElapsedTime(began));
        });
        RunningTask? previous;
        lock (_gate)
        {
            _tasks.Remove(task, out previous);
            _tasks[task] = new RunningTask(cancellation, answer, polls);
        }

        previous?.Cancellation.Cancel();
        return Reply.Null;
    }

    private async Task<Reply> AwaitAsync(string task)
    {
        RunningTask? running;
        lock (_gate)
        {
            _tasks.Remove(task, out running);
        }

        if (running is null)
        {
            return new Reply.Failure($"no task {task}");
        }

        var reply = await running.Answer;
        running.Polls.Keep();
        return reply;
    }

    private Reply Cancel(string task)
    {
        RunningTask? running;
        lock (_gate)
        {
            _tasks.Remove(task, out running);
        }

        if (running is null)
        {
            return new Reply.Failure($"no task {task}");
        }

        running.Cancellation.Cancel();
        return Reply.Null;
    }

    private async Task<Reply> CloseAsync(string name)
    {
        Entity? entity;
        lock (_gate)
        {
            _entities.Remove(name, out entity);
        }

        if (entity is not null)
        {
            await CloseAsync(name, entity);
        }

        return Reply.Null;
    }

    private static async Task CloseAsync(string name, Entity entity)
    {
        try
        {
            await entity.CloseAsync();
        }
        catch (Exception error)
        {
            Log.Warn($"Cannot close {name}: {error.Message}");
        }
    }

    private static string Name(string? name)
    {
        return name ?? throw new InvalidOperationException("The request lacks a name.");
    }

    // A cancel takes the task away, so no await keeps the polls of a cancelled task.
    private sealed record RunningTask(CancellationTokenSource Cancellation, Task<Reply> Answer, Polls Polls);
}

/// <summary>
///     The polls that a call made. They become the last polls of their clients when the orchestrator takes the answer
///     of the call: at once for a call, and at the await for a started call. A cancelled call keeps none, and the poll
///     of a closed client does not reach a new client of the same name.
/// </summary>
internal sealed class Polls
{
    private readonly Lock _gate = new();
    private readonly List<(ClientEntity Client, PolledMessages Batch)> _made = [];

    internal void Add(ClientEntity client, PolledMessages batch)
    {
        lock (_gate)
        {
            _made.Add((client, batch));
        }
    }

    internal void Keep()
    {
        lock (_gate)
        {
            foreach (var (client, batch) in _made)
            {
                client.KeepPoll(batch);
            }
        }
    }
}

internal abstract class Entity
{
    internal abstract ValueTask CloseAsync();
}

internal sealed class ClientEntity(IIggyClient client) : Entity
{
    // The SDK builds a checkpoint only from a read, so a position call takes it from the last poll of the client. The
    // poll goes away with the entity on close and on reset.
    private volatile PolledMessages? _lastPoll;

    internal IIggyClient Client => client;

    internal void KeepPoll(PolledMessages polled)
    {
        _lastPoll = polled;
    }

    /// <summary>The checkpoint of message <paramref name="message" />, counted from 0, of the last poll.</summary>
    internal Checkpoint CheckpointAt(uint message)
    {
        return (message <= int.MaxValue ? _lastPoll?.CheckpointAt((int)message) : null)
               ?? throw new InvalidOperationException($"The last poll of the client has no message {message}.");
    }

    internal override ValueTask CloseAsync()
    {
        client.Dispose();
        return ValueTask.CompletedTask;
    }
}

internal sealed class ReaderEntity(PartitionReader reader) : Entity
{
    // The reader takes one caller of NextAsync at a time.
    private readonly SemaphoreSlim _turn = new(1, 1);

    internal async Task<PolledMessages> NextAsync(CancellationToken token)
    {
        await _turn.WaitAsync(token);
        try
        {
            return await reader.NextAsync(token);
        }
        finally
        {
            _turn.Release();
        }
    }

    internal override ValueTask CloseAsync()
    {
        return reader.CloseAsync();
    }
}

internal sealed class ConsumerEntity(IggyConsumer consumer) : Entity
{
    // The consumer takes one receive loop at a time.
    private readonly SemaphoreSlim _turn = new(1, 1);

    /// <summary>The next message, or null when the consumer stream ended.</summary>
    internal async Task<ReceivedMessage?> NextAsync(CancellationToken token)
    {
        await _turn.WaitAsync(token);
        try
        {
            // Each call reads through a receive loop of its own. A canceled loop ends before the SDK hands a message
            // over, so the shutdown commits nothing that no call returned. A loop that an error ended stays ended,
            // and the next one reads on after that error.
            await using var messages = consumer.ReceiveAsync(token).GetAsyncEnumerator();
            if (await messages.MoveNextAsync())
            {
                return messages.Current;
            }

            token.ThrowIfCancellationRequested();
            return null;
        }
        finally
        {
            _turn.Release();
        }
    }

    internal override ValueTask CloseAsync()
    {
        return new ValueTask(consumer.ShutdownAsync());
    }
}
