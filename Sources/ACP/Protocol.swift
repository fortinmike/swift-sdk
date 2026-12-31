import ACPModel
import Foundation

/// Errors that can occur in the protocol layer.
public enum ProtocolError: Error, Sendable {
    /// The transport was closed before the operation could complete
    case transportClosed

    /// Received a response with an unknown or unexpected request ID
    case invalidResponseId(RequestId)

    /// A request timed out waiting for a response
    case timeout(method: String, requestId: RequestId)

    /// Received a JSON-RPC error response
    case jsonRpcError(code: Int, message: String, data: JsonValue?)

    /// Failed to encode request parameters
    case encodingFailed(underlying: Error)

    /// Failed to decode response data
    case decodingFailed(underlying: Error)
}

// MARK: - LocalizedError

extension ProtocolError: LocalizedError {
    public var errorDescription: String? {
        switch self {
        case .transportClosed:
            return "Transport was closed before operation could complete"

        case .invalidResponseId(let id):
            return "Received response with unknown request ID: \(id)"

        case .timeout(let method, let requestId):
            return "Request timed out: \(method) (ID: \(requestId))"

        case .jsonRpcError(let code, let message, let data):
            var desc = "JSON-RPC error \(code): \(message)"
            if let data = data {
                desc += " (data: \(data))"
            }
            return desc

        case .encodingFailed(let underlying):
            return "Failed to encode request parameters: \(underlying.localizedDescription)"

        case .decodingFailed(let underlying):
            return "Failed to decode response: \(underlying.localizedDescription)"
        }
    }
}

/// Manages JSON-RPC 2.0 protocol communication over a transport layer.
///
/// The Protocol layer sits above the transport layer and provides:
/// - Request/response correlation by ID
/// - Typed method invocations with automatic encoding/decoding
/// - Notification routing to registered handlers
/// - Error handling and timeout support
/// - Concurrent request management with actor isolation
///
/// ## Usage Example
///
/// ```swift
/// let transport = StdioTransport()
/// let protocol = Protocol(transport: transport)
///
/// // Start the protocol layer
/// try await protocol.start()
///
/// // Register notification handler
/// await protocol.onNotification(method: "session/update") { notification in
///     print("Received update: \(notification.params)")
/// }
///
/// // Send a request
/// let response = try await protocol.sendRequest(
///     method: "initialize",
///     params: ["version": "1.0"]
/// )
///
/// // Close when done
/// await protocol.close()
/// ```
public actor Protocol {
    // MARK: - Private Properties

    /// The underlying transport for message exchange
    private let transport: Transport
    private let handlerActor: (any Actor)?

    /// Request ID counter (auto-incrementing)
    private var nextRequestId: Int = 1

    /// Pending outgoing requests awaiting responses (requests we sent)
    private var pendingOutgoingRequests: [RequestId: CheckedContinuation<JsonRpcResponse, Error>] = [:]

    /// Timeout tasks for pending outgoing requests
    private var pendingTimeoutTasks: [RequestId: Task<Void, Never>] = [:]

    /// Pending incoming requests being processed (requests we received)
    private var pendingIncomingRequests: [RequestId: Task<Void, Never>] = [:]

    /// One handoff per incoming message. Resuming it allows the reader to dispatch the next message.
    private typealias HandlerStart = CheckedContinuation<Void, Never>
    private typealias NotificationHandler = nonisolated(nonsending) @Sendable (JsonRpcNotification) async -> Void
    private typealias RequestHandler = nonisolated(nonsending) @Sendable (JsonRpcRequest) async throws -> JsonValue
    private var notificationHandlers: [String: NotificationHandler] = [:]
    private var requestHandlers: [String: RequestHandler] = [:]
    private var pendingNotifications: [Int: Task<Void, Never>] = [:]
    private var nextNotificationId = 0

    /// Continuation for the error stream
    private var errorContinuation: AsyncStream<ProtocolError>.Continuation?

    /// Message processing task
    private var messageTask: Task<Void, Never>?

    /// Default timeout in seconds
    private let defaultTimeoutSeconds: TimeInterval

    /// Timeout for graceful cancellation in seconds
    private let gracefulCancellationTimeoutSeconds: TimeInterval

    // MARK: - Public Properties

    /// Stream of protocol errors (non-fatal errors that don't stop the protocol)
    nonisolated public let errors: AsyncStream<ProtocolError>

    // MARK: - Initialization

    /// Creates a new protocol layer.
    ///
    /// - Parameters:
    ///   - transport: The transport to use for message exchange
    ///   - handlerActor: Actor on which handlers start. Defaults to this protocol instance.
    ///     The connection retains a supplied actor. Avoid passing an actor that owns this connection.
    ///   - defaultTimeoutSeconds: Default timeout for requests in seconds (default: 30)
    ///   - gracefulCancellationTimeoutSeconds: Timeout for waiting for graceful cancellation (default: 1)
    public init(
        transport: Transport,
        handlerActor: (any Actor)? = nil,
        defaultTimeoutSeconds: TimeInterval = 30,
        gracefulCancellationTimeoutSeconds: TimeInterval = 1
    ) {
        self.transport = transport
        self.handlerActor = handlerActor
        self.defaultTimeoutSeconds = defaultTimeoutSeconds
        self.gracefulCancellationTimeoutSeconds = gracefulCancellationTimeoutSeconds

        // Create error stream
        var continuation: AsyncStream<ProtocolError>.Continuation?
        self.errors = AsyncStream { continuation = $0 }
        self.errorContinuation = continuation
    }

    // MARK: - Lifecycle

    /// Starts the transport and begins processing incoming messages, including cancellation.
    ///
    /// - Throws: ProtocolError if the transport fails to start
    public func start() async throws {
        // Start transport
        try await transport.start()

        messageTask = Task { [weak self] in
            await self?.processMessages()
        }
    }

    /// Closes the protocol connection.
    ///
    /// This method:
    /// 1. Cancels all pending requests
    /// 2. Closes the underlying transport
    /// 3. Cleans up resources
    public func close() async {
        // Cancel message processing
        messageTask?.cancel()
        messageTask = nil
        for task in pendingNotifications.values {
            task.cancel()
        }
        pendingNotifications.removeAll()

        // Cancel all timeout tasks
        for (_, task) in pendingTimeoutTasks {
            task.cancel()
        }
        pendingTimeoutTasks.removeAll()

        // Fail all pending outgoing requests
        for (_, continuation) in pendingOutgoingRequests {
            continuation.resume(throwing: ProtocolError.transportClosed)
        }
        pendingOutgoingRequests.removeAll()

        // Cancel all pending incoming requests
        for (_, task) in pendingIncomingRequests {
            task.cancel()
        }
        pendingIncomingRequests.removeAll()

        // Close transport
        await transport.close()

        // Finish error stream
        errorContinuation?.finish()
        errorContinuation = nil
    }

    // MARK: - Cancellation Support

    /// Handles an incoming cancel request notification.
    private func handleCancelRequest(_ notification: JsonRpcNotification) async {
        // Decode the cancel notification
        guard let params = notification.params else { return }

        do {
            let data = try JSONEncoder().encode(params)
            let cancelNotification = try JSONDecoder().decode(CancelRequestNotification.self, from: data)

            // Find and cancel the pending incoming request
            if let task = pendingIncomingRequests.removeValue(forKey: cancelNotification.requestId) {
                task.cancel()
            }
        } catch {
            // Log but don't fail - malformed cancel notifications should be ignored
            errorContinuation?.yield(.decodingFailed(underlying: error))
        }
    }

    /// Sends a cancel request notification to the other side.
    private func sendCancelNotification(requestId: RequestId) async {
        let cancelNotification = CancelRequestNotification(requestId: requestId)
        do {
            try await sendNotification(method: "$/cancel_request", params: cancelNotification)
        } catch {
            // Best effort - don't fail if cancel notification can't be sent
            errorContinuation?.yield(.encodingFailed(underlying: error))
        }
    }

    /// Cancels all pending incoming requests (requests we are handling).
    public func cancelPendingIncomingRequests() async {
        for (_, task) in pendingIncomingRequests {
            task.cancel()
        }
        pendingIncomingRequests.removeAll()
    }

    /// Cancels all pending outgoing requests (requests we are waiting for).
    public func cancelPendingOutgoingRequests(error: Error = CancellationError()) async {
        for (_, task) in pendingTimeoutTasks {
            task.cancel()
        }
        pendingTimeoutTasks.removeAll()

        for (_, continuation) in pendingOutgoingRequests {
            continuation.resume(throwing: error)
        }
        pendingOutgoingRequests.removeAll()
    }

    // MARK: - Request Management

    /// Sends a request and awaits the response.
    ///
    /// If the calling task is cancelled, this method sends a `$/cancelRequest` notification
    /// to the other side and waits briefly for a graceful cancellation response.
    ///
    /// - Parameters:
    ///   - method: The JSON-RPC method name
    ///   - params: The method parameters (must be Encodable)
    ///   - timeoutSeconds: Optional timeout override in seconds (uses default if nil)
    ///
    /// - Returns: The JSON-RPC response
    /// - Throws: ProtocolError if the request fails, times out, or is cancelled
    public func sendRequest(
        method: String,
        params: (any Encodable)? = nil,
        timeoutSeconds: TimeInterval? = nil
    ) async throws -> JsonRpcResponse {
        // Generate request ID
        let requestId = generateRequestId()

        // Encode params
        let paramsValue: JsonValue?
        if let params = params {
            do {
                let data = try JSONEncoder().encode(AnyEncodable(params))
                paramsValue = try JSONDecoder().decode(JsonValue.self, from: data)
            } catch {
                throw ProtocolError.encodingFailed(underlying: error)
            }
        } else {
            paramsValue = nil
        }

        // Create request message
        let request = JsonRpcRequest(id: requestId, method: method, params: paramsValue)
        let message = JsonRpcMessage.request(request)

        // Wait for response with timeout and cancellation handling
        let effectiveTimeout = timeoutSeconds ?? defaultTimeoutSeconds

        // Use withTaskCancellationHandler to properly handle cancellation
        // We need to capture `self` weakly since the closure runs synchronously
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<JsonRpcResponse, Error>) in
                // Store continuation FIRST (before sending request)
                self.pendingOutgoingRequests[requestId] = continuation

                // Schedule timeout task if finite and within UInt64 nanosecond range (~292 years)
                let maxSleepSeconds = 86_400.0 * 365.0
                if effectiveTimeout.isFinite && effectiveTimeout > 0 && effectiveTimeout <= maxSleepSeconds {
                    let delayNanoseconds = UInt64(effectiveTimeout * 1_000_000_000)
                    let timeoutTask = Task { [weak self] in
                        do {
                            try await Task.sleep(nanoseconds: delayNanoseconds)
                        } catch {
                            return
                        }
                        guard !Task.isCancelled, let self else { return }
                        await self.handleTimeout(requestId: requestId, method: method)
                    }
                    self.pendingTimeoutTasks[requestId] = timeoutTask
                }

                // Start a task to send the request
                Task { [weak self] in
                    guard let self = self else {
                        return
                    }

                    do {
                        try await self.transport.send(message)
                    } catch is CancellationError {
                        // Task was cancelled - this is expected
                    } catch {
                        await self.handleTransportError(requestId: requestId, error: error)
                    }
                }
            }
        } onCancel: { [weak self] in
            // This runs synchronously when the outer task is cancelled
            // We need to dispatch to an actor-isolated context via a detached task
            // Using unstructured concurrency since onCancel is synchronous
            let capturedSelf = self
            let capturedRequestId = requestId
            Task.detached {
                guard let strongSelf = capturedSelf else { return }
                await strongSelf.handleRequestCancellation(requestId: capturedRequestId)
            }
        }
    }

    /// Handle cancellation of an outgoing request.
    ///
    /// This method sends a cancel notification and waits briefly (up to gracefulCancellationTimeoutSeconds)
    /// for the request to complete gracefully. If the request doesn't complete in time, it's forcibly cancelled.
    private func handleRequestCancellation(requestId: RequestId) async {
        pendingTimeoutTasks.removeValue(forKey: requestId)?.cancel()
        // Send cancel notification to the other side
        await sendCancelNotification(requestId: requestId)

        // Wait for graceful cancellation (up to gracefulCancellationTimeoutSeconds)
        // The request handler may finish its cleanup work within this time
        let startTime = Date()
        let checkInterval: UInt64 = 50_000_000 // 50ms
        while Date().timeIntervalSince(startTime) < gracefulCancellationTimeoutSeconds {
            // Check if the request was already completed (response received or error)
            if pendingOutgoingRequests[requestId] == nil {
                return // Request completed gracefully
            }
            try? await Task.sleep(nanoseconds: checkInterval)
        }

        // Graceful timeout expired - force cancel if still pending
        pendingTimeoutTasks.removeValue(forKey: requestId)?.cancel()
        if let continuation = pendingOutgoingRequests.removeValue(forKey: requestId) {
            continuation.resume(throwing: CancellationError())
        }
    }

    /// Handle request timeout.
    private func handleTimeout(requestId: RequestId, method: String) {
        pendingTimeoutTasks.removeValue(forKey: requestId)
        if let continuation = pendingOutgoingRequests.removeValue(forKey: requestId) {
            continuation.resume(throwing: ProtocolError.timeout(method: method, requestId: requestId))
        }
    }

    /// Handle transport error during request.
    private func handleTransportError(requestId: RequestId, error: Error) {
        pendingTimeoutTasks.removeValue(forKey: requestId)?.cancel()
        if let continuation = pendingOutgoingRequests.removeValue(forKey: requestId) {
            continuation.resume(throwing: error)
        }
    }

    /// Sends a notification (no response expected).
    ///
    /// - Parameters:
    ///   - method: The JSON-RPC method name
    ///   - params: The method parameters (must be Encodable)
    ///
    /// - Throws: ProtocolError if the notification fails to send
    public func sendNotification(
        method: String,
        params: (any Encodable)? = nil
    ) async throws {
        // Encode params
        let paramsValue: JsonValue?
        if let params = params {
            do {
                let data = try JSONEncoder().encode(AnyEncodable(params))
                paramsValue = try JSONDecoder().decode(JsonValue.self, from: data)
            } catch {
                throw ProtocolError.encodingFailed(underlying: error)
            }
        } else {
            paramsValue = nil
        }

        // Create notification
        let notification = JsonRpcNotification(method: method, params: paramsValue)
        let message = JsonRpcMessage.notification(notification)

        // Send via transport (fire and forget)
        try await transport.send(message)
    }

    // MARK: - Handler Registration

    /// Starts the handler on the connection's handler actor in wire order. Apply ordered
    /// changes before suspending or switching actors.
    public func onNotification(
        method: String,
        handler: nonisolated(nonsending) @escaping @Sendable (JsonRpcNotification) async -> Void
    ) {
        notificationHandlers[method] = handler
    }

    /// Starts the handler in wire order with incoming notifications and requests.
    /// It can suspend to await a reply without holding up later messages.
    public func onRequest(
        method: String,
        handler: nonisolated(nonsending) @escaping @Sendable (JsonRpcRequest) async throws -> JsonValue
    ) {
        requestHandlers[method] = handler
    }

    /// Schedule the reader's continuation on the same actor before invoking the handler.
    /// That actor can resume the reader only after the handler suspends, returns or throws.
    private static func deliver<Message: Sendable, Output: Sendable>(
        _ message: Message,
        on receiver: isolated any Actor,
        started: HandlerStart,
        handler: nonisolated(nonsending) @Sendable (Message) async throws -> Output
    ) async rethrows -> Output {
        Task { resumeReader(on: receiver, started: started) }
        return try await handler(message)
    }

    private static func resumeReader(on receiver: isolated any Actor, started: HandlerStart) {
        started.resume()
    }

    // MARK: - Private Methods

    /// Generates a unique request ID.
    private func generateRequestId() -> RequestId {
        let id = nextRequestId
        nextRequestId += 1
        return .int(id)
    }

    /// Processes incoming messages from the transport.
    private func processMessages() async {
        for await message in transport.messages {
            guard !Task.isCancelled else { break }
            switch message {
            case .request(let request):
                await handleRequest(request)

            case .response(let response):
                await handleResponse(response)

            case .error(let error):
                await handleError(error)

            case .notification(let notification):
                await handleNotification(notification)
            }
        }

        // Transport closed - fail all pending outgoing requests so callers don't hang.
        for (_, continuation) in pendingOutgoingRequests {
            continuation.resume(throwing: ProtocolError.transportClosed)
        }
        pendingOutgoingRequests.removeAll()
    }

    /// Handles an incoming request from the agent.
    private func handleRequest(_ request: JsonRpcRequest) async {
        guard let handler = requestHandlers[request.method] else {
            // No handler registered - send method not found error
            let errorResponse = JsonRpcError(
                id: request.id,
                error: JsonRpcError.ErrorInfo(
                    code: -32601,
                    message: "Method not found: \(request.method)",
                    data: nil
                )
            )
            let message = JsonRpcMessage.error(errorResponse)
            do {
                try await transport.send(message)
            } catch {
                errorContinuation?.yield(.encodingFailed(underlying: error))
            }
            return
        }

        await withCheckedContinuation { started in
            pendingIncomingRequests[request.id] = Task {
                await respond(to: request, using: handler, started: started)
                pendingIncomingRequests[request.id] = nil
            }
        }
    }

    private func respond(to request: JsonRpcRequest, using handler: RequestHandler, started: HandlerStart) async {
        do {
            // Execute handler
            let result = try await Self.deliver(request, on: handlerActor ?? self, started: started, handler: handler)
            let response = JsonRpcResponse(id: request.id, result: result)
            let message = JsonRpcMessage.response(response)
            try await transport.send(message)
        } catch is CancellationError {
            // Request was cancelled - send cancelled error response
            let errorResponse = JsonRpcError(
                id: request.id,
                error: JsonRpcError.ErrorInfo(
                    code: -32800, // Request cancelled
                    message: "Request cancelled",
                    data: nil
                )
            )
            let message = JsonRpcMessage.error(errorResponse)
            do {
                try await transport.send(message)
            } catch {
                errorContinuation?.yield(.encodingFailed(underlying: error))
            }
        } catch {
            // Handler threw error - send error response
            // Check for errors that provide their own error code
            let errorCode = jsonRpcErrorCode(for: error)
            let errorResponse = JsonRpcError(
                id: request.id,
                error: JsonRpcError.ErrorInfo(
                    code: errorCode,
                    message: error.localizedDescription,
                    data: nil
                )
            )
            let message = JsonRpcMessage.error(errorResponse)
            do {
                try await transport.send(message)
            } catch {
                errorContinuation?.yield(.encodingFailed(underlying: error))
            }
        }
    }

    /// Handles an incoming response.
    private func handleResponse(_ response: JsonRpcResponse) async {
        pendingTimeoutTasks.removeValue(forKey: response.id)?.cancel()
        guard let continuation = pendingOutgoingRequests.removeValue(forKey: response.id) else {
            errorContinuation?.yield(.invalidResponseId(response.id))
            return
        }

        continuation.resume(returning: response)
    }

    /// Handles an incoming error response.
    private func handleError(_ error: JsonRpcError) async {
        if let id = error.id {
            pendingTimeoutTasks.removeValue(forKey: id)?.cancel()
        }
        guard let id = error.id,
              let continuation = pendingOutgoingRequests.removeValue(forKey: id) else {
            if let id = error.id {
                errorContinuation?.yield(.invalidResponseId(id))
            } else {
                errorContinuation?.yield(.jsonRpcError(
                    code: error.error.code,
                    message: error.error.message,
                    data: error.error.data
                ))
            }
            return
        }

        // Check if this is a cancellation error
        if error.error.code == -32800 {
            continuation.resume(throwing: CancellationError())
        } else {
            let protocolError = ProtocolError.jsonRpcError(
                code: error.error.code,
                message: error.error.message,
                data: error.error.data
            )
            continuation.resume(throwing: protocolError)
        }
    }

    /// Handles an incoming notification without waiting for the handler to finish.
    private func handleNotification(_ notification: JsonRpcNotification) async {
        if notification.method == "$/cancel_request" {
            await handleCancelRequest(notification)
        }
        guard let handler = notificationHandlers[notification.method] else { return }

        let id = nextNotificationId
        nextNotificationId += 1
        await withCheckedContinuation { started in
            pendingNotifications[id] = Task {
                await Self.deliver(notification, on: handlerActor ?? self, started: started, handler: handler)
                pendingNotifications[id] = nil
            }
        }
    }

    /// Get JSON-RPC error code for an error.
    ///
    /// Checks if the error conforms to `JsonRpcErrorConvertible` protocol
    /// and uses its error code, otherwise returns the generic internal error code.
    private nonisolated func jsonRpcErrorCode(for error: Error) -> Int {
        if let convertible = error as? JsonRpcErrorConvertible {
            return convertible.errorCode
        }
        return -32603 // Internal error
    }
}

// MARK: - JsonRpcErrorConvertible Protocol

/// Protocol for errors that can provide their own JSON-RPC error code.
public protocol JsonRpcErrorConvertible: Error {
    /// The JSON-RPC error code for this error.
    var errorCode: Int { get }
}

// MARK: - Type Erasure

/// Type-erased wrapper for Encodable types.
private struct AnyEncodable: Encodable {
    private let _encode: (Encoder) throws -> Void

    init<T: Encodable>(_ value: T) {
        _encode = { try value.encode(to: $0) }
    }

    func encode(to encoder: Encoder) throws {
        try _encode(encoder)
    }
}
