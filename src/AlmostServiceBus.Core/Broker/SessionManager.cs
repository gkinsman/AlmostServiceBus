using System.Collections.Concurrent;

namespace AlmostServiceBus.Core.Broker;

/// <summary>
/// Holds per-session state including a priority queue that delivers messages
/// in sequence-number order (FIFO), regardless of the order concurrent
/// producers write to it.
/// </summary>
public class SessionState
{
    private readonly PriorityQueue<BrokeredMessage, long> _messages = new();
    private readonly SemaphoreSlim _signal = new(0);
    private readonly object _lock = new();
    private int _messageCount;

    // Lock state is private — mutations only through TryLock/Unlock/RenewLock,
    // which must be called under SessionManager._acceptLock.
    private string? _lockedBy;
    private long _lockedUntilTicks;

    public string SessionId { get; }
    public byte[]? UserState { get; set; }

    /// <summary>When <see cref="UserState"/> was last set to a value; null while it has none.</summary>
    public DateTimeOffset? StateUpdatedAt { get; internal set; }

    // Listing order (see SessionManager.ListSessions). 0 = not listed in that group.
    internal long StateOrder;
    internal long ActiveOrder;

    public int MessageCount => _messageCount;

    /// <summary>Current lock holder, or null if unlocked. Read-only outside SessionManager.</summary>
    public string? LockedBy => _lockedBy;

    /// <summary>UTC expiry of the current lock. Read-only outside SessionManager.</summary>
    public DateTimeOffset LockedUntil
    {
        get
        {
            var ticks = Interlocked.Read(ref _lockedUntilTicks);
            return ticks == 0 ? default : new DateTimeOffset(ticks, TimeSpan.Zero);
        }
    }

    public bool IsLocked => _lockedBy is not null && DateTimeOffset.UtcNow < LockedUntil;

    public SessionState(string sessionId)
    {
        SessionId = sessionId;
    }

    /// <summary>
    /// Attempts to acquire the session lock for the given receiver.
    /// Must be called under <see cref="SessionManager._acceptLock"/>.
    /// Returns true if the lock was acquired (session was unlocked).
    /// </summary>
    internal bool TryLock(string receiverId, TimeSpan duration)
    {
        if (IsLocked)
            return false;

        _lockedBy = receiverId;
        Interlocked.Exchange(ref _lockedUntilTicks, LockDeadline.Next(LockedUntil, duration).UtcTicks);
        return true;
    }

    /// <summary>
    /// Releases the session lock.
    /// Must be called under <see cref="SessionManager._acceptLock"/>.
    /// </summary>
    internal void Unlock()
    {
        _lockedBy = null;
        Interlocked.Exchange(ref _lockedUntilTicks, 0);
    }

    /// <summary>
    /// Extends the session lock by the given duration from now.
    /// Must be called under <see cref="SessionManager._acceptLock"/>.
    /// Returns the new expiry, or null if the session is not locked.
    /// </summary>
    internal DateTimeOffset? RenewLock(TimeSpan duration)
    {
        if (!IsLocked)
            return null;

        var newExpiry = LockDeadline.Next(LockedUntil, duration);
        Interlocked.Exchange(ref _lockedUntilTicks, newExpiry.UtcTicks);
        return newExpiry;
    }

    /// <summary>
    /// Adds a message to the session, ordered by <see cref="BrokeredMessage.SequenceNumber"/>.
    /// Thread-safe.
    /// </summary>
    public void Enqueue(BrokeredMessage message)
    {
        lock (_lock)
        {
            _messages.Enqueue(message, message.SequenceNumber);
            Interlocked.Increment(ref _messageCount);
        }

        _signal.Release();
    }

    /// <summary>
    /// Attempts to dequeue the message with the lowest sequence number.
    /// Returns <c>false</c> when the queue is empty.
    /// </summary>
    public bool TryDequeue(out BrokeredMessage? message)
    {
        lock (_lock)
        {
            if (_messages.Count > 0)
            {
                message = _messages.Dequeue();
                Interlocked.Decrement(ref _messageCount);
                return true;
            }
        }

        message = null;
        return false;
    }

    /// <summary>
    /// Takes a specific message out of the session (an expired one), so next-available session
    /// selection doesn't pick a session that only holds messages nobody can receive.
    /// </summary>
    public bool TryRemove(BrokeredMessage message)
    {
        lock (_lock)
        {
            if (!_messages.Remove(message, out _, out _, ReferenceEqualityComparer.Instance))
                return false;
            Interlocked.Decrement(ref _messageCount);
            return true;
        }
    }

    /// <summary>
    /// Asynchronously waits until at least one message is available.
    /// </summary>
    public Task WaitToReadAsync(CancellationToken ct) => _signal.WaitAsync(ct);
}

public class SessionManager
{
    private readonly ConcurrentDictionary<string, SessionState> _sessions = new(StringComparer.OrdinalIgnoreCase);
    private readonly TimeSpan _lockDuration;
    private readonly Lock _acceptLock = new();
    private long _listOrder;

    /// <summary>Clock for <see cref="SessionState.StateUpdatedAt"/>.</summary>
    public TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    public SessionManager(TimeSpan lockDuration)
    {
        _lockDuration = lockDuration;
    }

    /// <summary>
    /// Routes a message to the appropriate session channel by SessionId.
    /// Creates the session lazily if it doesn't exist.
    /// </summary>
    public void Enqueue(BrokeredMessage message)
    {
        if (string.IsNullOrEmpty(message.SessionId))
            throw new InvalidOperationException("Messages sent to a session-enabled queue must have a SessionId.");

        var session = _sessions.GetOrAdd(message.SessionId, id => new SessionState(id));
        StampActive(session);
        session.Enqueue(message);
    }

    private void StampActive(SessionState session) =>
        Interlocked.CompareExchange(ref session.ActiveOrder, Interlocked.Increment(ref _listOrder), 0);

    /// <summary>
    /// Locks a session for exclusive access by a receiver.
    /// If sessionId is null, picks the next available session (one with messages, not locked).
    /// Returns null if no session is available.
    /// </summary>
    public SessionState? TryAcceptSession(string? sessionId, string receiverId)
    {
        lock (_acceptLock)
        {
            if (sessionId is not null)
            {
                // Real Service Bus locks a named session even when it has no messages yet (that is how a
                // client sets state on a new session); only a session another receiver holds is refused.
                var specific = _sessions.GetOrAdd(sessionId, id => new SessionState(id));
                return specific.TryLock(receiverId, _lockDuration) ? specific : null;
            }

            // Next available: find an unlocked session with messages
            foreach (var session in _sessions.Values)
            {
                if (session.MessageCount > 0 && session.TryLock(receiverId, _lockDuration))
                    return session;
            }

            return null;
        }
    }

    /// <summary>
    /// Releases the session lock.
    /// </summary>
    public void ReleaseSession(string sessionId)
    {
        lock (_acceptLock)
        {
            if (_sessions.TryGetValue(sessionId, out var session))
                session.Unlock();
        }
    }

    /// <summary>
    /// Releases the session lock if <paramref name="receiverId"/> still holds it. A receiver whose
    /// lock expired must not, on closing, release the lock another receiver has since taken.
    /// </summary>
    public void ReleaseSession(string sessionId, string? receiverId)
    {
        lock (_acceptLock)
        {
            if (_sessions.TryGetValue(sessionId, out var session)
                && (receiverId is null || string.Equals(session.LockedBy, receiverId, StringComparison.Ordinal)))
                session.Unlock();
        }
    }

    /// <summary>Whether <paramref name="receiverId"/> holds an unexpired lock on the session.</summary>
    public static bool IsHeldBy(SessionState session, string? receiverId) =>
        session.IsLocked && string.Equals(session.LockedBy, receiverId, StringComparison.Ordinal);

    /// <summary>
    /// Extends the session lock duration.
    /// </summary>
    public DateTimeOffset? RenewSessionLock(string sessionId)
    {
        lock (_acceptLock)
        {
            if (!_sessions.TryGetValue(sessionId, out var session))
                return null;

            return session.RenewLock(_lockDuration);
        }
    }

    public bool TryRemove(BrokeredMessage message) =>
        message.SessionId is not null
        && _sessions.TryGetValue(message.SessionId, out var session)
        && session.TryRemove(message);

    public byte[]? GetSessionState(string sessionId)
    {
        return _sessions.TryGetValue(sessionId, out var session) ? session.UserState : null;
    }

    public void SetSessionState(string sessionId, byte[]? state)
    {
        var session = _sessions.GetOrAdd(sessionId, id => new SessionState(id));
        lock (session)
        {
            session.UserState = state;
            if (state is null)
            {
                session.StateUpdatedAt = null;
                session.StateOrder = 0;
            }
            else
            {
                session.StateUpdatedAt = TimeProvider.GetUtcNow();
                if (session.StateOrder == 0)
                    session.StateOrder = Interlocked.Increment(ref _listOrder);
            }
        }
    }

    /// <summary>
    /// The session ids <c>com.microsoft:get-message-sessions</c> returns, in the order real Service Bus does.
    /// </summary>
    /// <param name="updatedAfter">
    /// Null lists every session with session state or messages (<paramref name="liveSessionIds"/>); a time lists only
    /// the sessions whose state was set after it.
    /// </param>
    /// <param name="liveSessionIds">
    /// Sessions that have any message in the entity: available, locked, deferred or scheduled.
    /// </param>
    /// <remarks>
    /// Recorded against a real namespace: sessions with state come first, in the order their state was first set
    /// (clearing it drops the session from that group); then sessions that only have messages, in the order they
    /// gained them. A session that empties and fills again moves to the end. The emulator only notices a session
    /// emptying when sessions are listed, so one that empties and refills between two listings keeps its place.
    /// </remarks>
    public IReadOnlyList<string> ListSessions(DateTimeOffset? updatedAfter, IReadOnlySet<string> liveSessionIds)
    {
        var withState = _sessions.Values
            .Where(s => s.UserState is not null && (updatedAfter is null || s.StateUpdatedAt > updatedAfter))
            .OrderBy(s => s.StateOrder)
            .Select(s => s.SessionId)
            .ToList();
        if (updatedAfter is not null)
            return withState;

        foreach (var session in _sessions.Values)
        {
            if (!liveSessionIds.Contains(session.SessionId))
                Interlocked.Exchange(ref session.ActiveOrder, 0);
        }

        // Scheduled messages reach the session only when they fire.
        foreach (var id in liveSessionIds)
            StampActive(_sessions.GetOrAdd(id, i => new SessionState(i)));

        var stateIds = new HashSet<string>(withState, StringComparer.OrdinalIgnoreCase);
        var withMessages = _sessions.Values
            .Where(s => liveSessionIds.Contains(s.SessionId) && !stateIds.Contains(s.SessionId))
            .OrderBy(s => s.ActiveOrder)
            .Select(s => s.SessionId);
        return [.. withState, .. withMessages];
    }

    /// <summary>
    /// Returns whether the given session is currently locked by a receiver.
    /// Used by the lock sweep to skip messages whose session is still active.
    /// </summary>
    public bool IsSessionLocked(string sessionId)
    {
        lock (_acceptLock)
        {
            return _sessions.TryGetValue(sessionId, out var session) && session.IsLocked;
        }
    }

    public IReadOnlyCollection<string> GetAvailableSessionIds()
    {
        lock (_acceptLock)
        {
            return _sessions.Values
                .Where(s => s.MessageCount > 0 && !s.IsLocked)
                .Select(s => s.SessionId)
                .ToList();
        }
    }

    /// <summary>
    /// Returns all known session IDs with their lock status (for diagnostics).
    /// Snapshot is best-effort — lock state may change between read and use.
    /// </summary>
    public IReadOnlyList<string> GetSessionIds()
    {
        lock (_acceptLock)
        {
            return _sessions.Values
                .Select(s => $"{s.SessionId}(locked={s.IsLocked},by={s.LockedBy})")
                .ToList();
        }
    }
}
