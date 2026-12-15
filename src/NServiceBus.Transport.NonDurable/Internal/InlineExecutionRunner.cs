namespace NServiceBus;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;
using DelayedDelivery;
using Extensibility;
using Performance.TimeToBeReceived;
using Routing;
using Transport;

sealed class InlineExecutionRunner(
    string receiveAddress,
    TransportTransactionMode transactionMode,
    Action<string, Exception, CancellationToken> criticalErrorAction,
    NonDurableBroker broker,
    Func<CancellationToken> processingCancellationTokenAccessor,
    TimeSpan? transactionTimeout = null)
{
    public void Initialize(OnMessage onMessage, OnError onError)
    {
        this.onMessage = onMessage;
        this.onError = onError;
    }

    public void SetPump(NonDurableMessagePump pump) => this.pump = pump;

    public void SetDispatcher(IMessageDispatcher dispatcher) => this.dispatcher = dispatcher;

    public void UpdateProcessingCancellationTokenAccessor(Func<CancellationToken> accessor) => processingCancellationTokenAccessor = accessor;

    public Task Process(BrokerEnvelope envelope, CancellationToken cancellationToken = default) =>
        Process(envelope, includeCallerCancellation: false, cancellationToken);

    public Task ProcessInline(BrokerEnvelope envelope, CancellationToken cancellationToken = default) =>
        Process(envelope, includeCallerCancellation: true, cancellationToken);

    async Task Process(BrokerEnvelope envelope, bool includeCallerCancellation, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(envelope.Headers);
        var transportTransaction = new TransportTransaction();
        CommittableTransaction? committable = null;
        CommittableTransaction? errorCommittable = null;
        PendingEnvelopeEnlistment? enlistment = null;

        if (transactionMode == TransportTransactionMode.SendsAtomicWithReceive)
        {
            // Atomicity applies to the non-outbox saga + synchronized-storage case: the
            // NonDurable persistence enlists volatile into this CommittableTransaction via
            // the dedicated bag key. When the outbox is enabled, the persistence joins
            // NonDurableOutboxTransaction instead, which is NOT enlisted here and provides
            // its own consistency boundary.
            committable = CreateTransaction();
            transportTransaction.Set(NonDurableTransactionKeys.Transaction, committable);
            enlistment = new PendingEnvelopeEnlistment();
            committable.EnlistVolatile(enlistment, EnlistmentOptions.None);
            transportTransaction.Set(enlistment);
        }

        transportTransaction.Set(ReceivePipelineTransportTransactionMarker.Instance);

        var contextBag = new ContextBag();
        Activity? transportActivity = null;

        var inlineState = envelope.InlineState;
        if (inlineState != null)
        {
            transportTransaction.Set(inlineState.Scope);
            var dispatchContext = new InlineExecutionDispatchContext(inlineState.Scope, inlineState.Depth);
            transportTransaction.Set(dispatchContext);
            contextBag.Set(dispatchContext);
        }

        // StartProcess decides the correlation: parent-child when the message is processed
        // synchronously via inline execution, otherwise a root span with a link to the message
        // creation context. Clear Activity.Current only while creating the span so CreateActivity
        // with a default parent context does not fall back to the ambient activity (the send span
        // or handler activity in the inline execution path). If no transport activity is created,
        // preserve the caller's ambient activity for message processing.
        Activity? previousActivity = null;
        var processActivityStarted = false;
        if (NonDurableTransportTracing.HasListeners())
        {
            previousActivity = Activity.Current;
            Activity.Current = null;
            try
            {
                transportActivity = NonDurableTransportTracing.StartProcess(envelope, receiveAddress);
                processActivityStarted = transportActivity != null;
            }
#pragma warning disable CA1031 // telemetry must never break message processing
            catch (Exception)
#pragma warning restore CA1031
            {
                transportActivity = null;
            }

            if (!processActivityStarted)
            {
                Activity.Current = previousActivity;
            }
            else
            {
                // Core 10 makes the incoming message span a child of this Activity. Core 11 uses Activity.Current
                // instead. Remove this line when updating to Core 11, see When_updating_to_core_11.
                contextBag.Set(transportActivity!);
            }
        }

        var messageContext = new MessageContext(
            envelope.MessageId,
            headers,
            envelope.Body,
            transportTransaction,
            receiveAddress,
            contextBag);

        // No ambient transaction is published (Transaction.Current is intentionally never set).
        // The coordinator is shared ONLY under the dedicated cross-repo string key
        // NonDurableTransactionKeys.Transaction, which the NonDurable persistence reads directly.
        // Setting Transaction.Current here would leak it into the handler's synchronous prologue and
        // cause user connections (e.g. SqlConnection.Open with the default Enlist=true) to auto-enlist
        // into this transport-owned CommittableTransaction, which the runner then commits/disposes —
        // poisoning the connection pool (ObjectDisposedException). Mirrors the SQL transport
        // SendsAtomicWithReceive strategy (ProcessWithNativeTransaction), which never sets an ambient.

        var committed = false;
        var receiverProcessingCancellationToken = processingCancellationTokenAccessor();
        CancellationTokenSource? linkedProcessingCancellation = null;
        CancellationToken processingCancellationToken;
        if (!includeCallerCancellation || !cancellationToken.CanBeCanceled)
        {
            processingCancellationToken = receiverProcessingCancellationToken;
        }
        else if (!receiverProcessingCancellationToken.CanBeCanceled || cancellationToken == receiverProcessingCancellationToken)
        {
            processingCancellationToken = cancellationToken;
        }
        else
        {
            linkedProcessingCancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, receiverProcessingCancellationToken);
            processingCancellationToken = linkedProcessingCancellation.Token;
        }

        try
        {
            await onMessage(messageContext, processingCancellationToken).ConfigureAwait(false);

            if (committable != null)
            {
                committable.Commit();
                committed = true;
                await CommitPendingToBrokerAsync(enlistment!, processingCancellationToken).ConfigureAwait(false);
            }

            inlineState?.Scope.CompleteDispatchSuccess();
            NonDurableTransportTracing.MarkSuccess(transportActivity);

            // On successful processing the received envelope is fully consumed: return its
            // ArrayPool buffer exactly once. The retry, deferred-retry, terminal-failure and
            // hard-stop ownership paths below dispose (or transfer) the envelope themselves, so
            // the success path must not dispose twice. The retry clone (WithDeliveryAttempt)
            // shares this buffer, so the RetryRequired branch transfers ownership and returns
            // without disposing here.
            envelope.Dispose();
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !processingCancellationToken.IsCancellationRequested)
        {
            NonDurableTransportTracing.MarkError(transportActivity, ex, broker.GetCurrentTime());
            // A CommittableTransaction is single-use: once Commit() has succeeded it cannot be
            // rolled back (Rollback() on a committed tx throws TransactionException). If the
            // post-Commit enlisted-send flush threw, the saga/persistence mutations are already
            // committed; surface the flush failure to recoverability instead of attempting an
            // invalid rollback that would mask the original exception and leak pooled buffers.
            if (!committed)
            {
                committable?.Rollback();
            }

            if (committable != null)
            {
                // Publish a fresh error transaction for recoverability. Core's RecoverabilityExecutor
                // dispatches the error-queue move with DispatchConsistency.Default against
                // errorContext.TransportTransaction, so the move enlists into this tx and is
                // committed atomically on ErrorHandleResult.Handled (or rolled back on RetryRequired).
                errorCommittable = CreateTransaction();
                transportTransaction.Set(NonDurableTransactionKeys.Transaction, errorCommittable);
                enlistment = new PendingEnvelopeEnlistment();
                errorCommittable.EnlistVolatile(enlistment, EnlistmentOptions.None);
                transportTransaction.Set(enlistment);
            }

            var errorContext = new ErrorContext(
                ex,
                new Dictionary<string, string>(envelope.Headers),
                envelope.MessageId,
                envelope.Body,
                transportTransaction,
                envelope.DeliveryAttempt,
                receiveAddress,
                contextBag);

            var result = await HandleErrorAsync(errorContext, messageContext, processingCancellationToken).ConfigureAwait(false);

            if (result == ErrorHandleResult.Handled && errorCommittable != null)
            {
                // errorCommittable.Commit() may throw TransactionAbortedException if an RM
                // enlisted via the bag key force-rolls back at Prepare. If Commit() succeeded
                // and the subsequent flush threw, the tx is already committed and must not be
                // rolled back (Rollback on a committed tx throws TransactionException and would
                // mask the flush failure). Mirror the main-path committed-flag discipline.
                var errorCommitted = false;
                try
                {
                    errorCommittable.Commit();
                    errorCommitted = true;
                    await CommitPendingToBrokerAsync(enlistment!, processingCancellationToken).ConfigureAwait(false);
                }
                catch (Exception commitEx) when (commitEx is not OperationCanceledException || !processingCancellationToken.IsCancellationRequested)
                {
                    if (!errorCommitted)
                    {
                        errorCommittable.Rollback();
                    }
                    throw;
                }
            }
            else
            {
                errorCommittable?.Rollback();
            }

            if (result == ErrorHandleResult.RetryRequired)
            {
                if (inlineState != null && pump != null)
                {
                    pump.TrackPendingInlineScope(inlineState.Scope);
                }

                var retryEnvelope = envelope.WithDeliveryAttempt(envelope.DeliveryAttempt + 1);
                var retryQueue = broker.GetOrCreateQueue(receiveAddress);
                await retryQueue.Enqueue(retryEnvelope, CancellationToken.None).ConfigureAwait(false);
                return;
            }

            if (IsDeferredRetry(errorContext.TransportTransaction))
            {
                envelope.Dispose();
                return;
            }

            inlineState?.Scope.CompleteDispatchFailure(ex);
            envelope.Dispose();
        }
        finally
        {
            linkedProcessingCancellation?.Dispose();
            committable?.Dispose();
            errorCommittable?.Dispose();
            NonDurableTransportTracing.StopActivity(transportActivity, previousActivity);
        }
    }

    async Task<ErrorHandleResult> HandleErrorAsync(
        ErrorContext errorContext,
        MessageContext messageContext,
        CancellationToken cancellationToken)
    {
        try
        {
            return await onError(errorContext, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception onErrorException) when (onErrorException is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            criticalErrorAction($"Failed to execute recoverability policy for message with native ID: `{messageContext.NativeMessageId}`", onErrorException, cancellationToken);
            return ErrorHandleResult.RetryRequired;
        }
    }

    async Task CommitPendingToBrokerAsync(PendingEnvelopeEnlistment enlistment, CancellationToken cancellationToken)
    {
        var envelopes = enlistment.GetPendingAndClear();
        if (envelopes.Count == 0)
        {
            return;
        }

        if (dispatcher == null)
        {
            foreach (var envelope in envelopes)
            {
                var queue = broker.GetOrCreateQueue(envelope.Destination);
                await queue.Enqueue(envelope, cancellationToken).ConfigureAwait(false);
                envelope.Dispose();
            }
            return;
        }

        var operations = new TransportOperation[envelopes.Count];
        for (var i = 0; i < envelopes.Count; i++)
        {
            var pending = envelopes[i];
            operations[i] = new TransportOperation(
                new OutgoingMessage(pending.MessageId, new Dictionary<string, string>(pending.Headers), pending.Body),
                new UnicastAddressTag(pending.Destination),
                CreateDispatchProperties(pending),
                DispatchConsistency.Default);
        }

        try
        {
            await dispatcher.Dispatch(new TransportOperations(operations), new TransportTransaction(), cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            foreach (var envelope in envelopes)
            {
                envelope.Dispose();
            }
        }
    }

    DispatchProperties CreateDispatchProperties(BrokerEnvelope pending)
    {
        var properties = new DispatchProperties();

        if (pending.DeliverAt.HasValue)
        {
            properties.DoNotDeliverBefore = new DoNotDeliverBefore(pending.DeliverAt.Value);
        }

        if (pending.DiscardAfter.HasValue)
        {
            var remaining = pending.DiscardAfter.Value - broker.GetCurrentTime();
            properties.DiscardIfNotReceivedBefore = new DiscardIfNotReceivedBefore(remaining <= TimeSpan.Zero ? TimeSpan.Zero : remaining);
        }

        return properties;
    }

    static bool IsDeferredRetry(TransportTransaction transportTransaction) =>
        transportTransaction.TryGet<RecoverabilityAction>(out var action) &&
        action is DelayedRetry or ImmediateRetry;

    // The transaction's timer only aborts the transaction; it never cancels the handler. A handler that outlives
    // the timeout runs to completion and then fails at Commit(). Resolving TransactionManager.DefaultTimeout here,
    // rather than when the transport is configured, keeps the behavior of the parameterless constructor.
    CommittableTransaction CreateTransaction() => new(transactionTimeout ?? TransactionManager.DefaultTimeout);

    OnMessage onMessage = null!;
    OnError onError = null!;
    IMessageDispatcher? dispatcher;
    NonDurableMessagePump? pump;
    Func<CancellationToken> processingCancellationTokenAccessor = processingCancellationTokenAccessor;
}