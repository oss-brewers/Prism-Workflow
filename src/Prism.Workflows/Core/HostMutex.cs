namespace Prism.Workflows.Core;

/// <summary>
/// A named lock across the replicas of a deployment, for work that one replica at a time should do —
/// retention, for one. Not for correctness of the run path, which the instance store's claim and
/// conditional transitions give on their own.
/// </summary>
public interface IHostMutex
{
    /// <summary>
    /// Takes the lock if nobody holds it. Returns a handle that releases it when disposed, or null when
    /// another holder has it.
    /// </summary>
    ValueTask<IAsyncDisposable?> TryAcquireAsync(string name, CancellationToken cancellationToken);
}

/// <summary>
/// The in-process default: correct for one replica, and for several only when they share the process.
/// A store package for a shared database registers one that the database enforces.
/// </summary>
public sealed class InProcessHostMutex : IHostMutex
{
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, SemaphoreSlim> _locks = new(StringComparer.Ordinal);

    public ValueTask<IAsyncDisposable?> TryAcquireAsync(string name, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        SemaphoreSlim gate = _locks.GetOrAdd(name, _ => new SemaphoreSlim(1, 1));
        return ValueTask.FromResult<IAsyncDisposable?>(gate.Wait(0) ? new Release(gate) : null);
    }

    private sealed class Release(SemaphoreSlim gate) : IAsyncDisposable
    {
        private int _released;

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                gate.Release();
            }

            return ValueTask.CompletedTask;
        }
    }
}
