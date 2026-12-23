package com.ome.api;

import com.ome.core.CancelResult;
import com.ome.core.MatchResult;
import com.ome.core.OrderLimits;
import com.ome.core.OrderType;
import com.ome.engine.EngineOutput;
import com.ome.engine.EngineRuntime;
import com.ome.engine.EngineUnavailableException;
import com.ome.engine.OrderStateView;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriUtils;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final EngineRuntime engineRuntime;
    private final long requestTimeoutMs;

    public OrderController(EngineRuntime engineRuntime, OmeProperties properties) {
        this.engineRuntime = engineRuntime;
        this.requestTimeoutMs = properties.getApi().getRequestTimeoutMs();
    }

    @PostMapping
    public ResponseEntity<?> submitOrder(@RequestBody SubmitOrderRequest request) {
        String clientOrderId = validateIdentifier(
                request.clientOrderId(), "clientOrderId", OrderLimits.MAX_CLIENT_ORDER_ID_LENGTH);
        String normalizedSymbol = request.symbol() == null
                ? null
                : request.symbol().trim().toUpperCase(Locale.ROOT);
        String symbol = validateIdentifier(normalizedSymbol, "symbol", OrderLimits.MAX_SYMBOL_LENGTH);
        if (request.side() == null) {
            throw new IllegalArgumentException("side must be BUY or SELL");
        }
        if (request.type() == null) {
            throw new IllegalArgumentException("type must be LIMIT or MARKET");
        }
        if (request.quantity() == null) {
            throw new IllegalArgumentException("quantity must be between 1 and " + OrderLimits.MAX_QUANTITY);
        }
        String qtyErr = OrderLimits.validateQuantity(request.quantity());
        if (qtyErr != null) {
            throw new IllegalArgumentException(qtyErr);
        }

        long price = 0L;
        if (request.type() == OrderType.LIMIT) {
            if (request.price() == null) {
                throw new IllegalArgumentException(
                        "price must be between 1 and " + OrderLimits.MAX_PRICE + " ticks for LIMIT orders");
            }
            String priceErr = OrderLimits.validateLimitPrice(request.price());
            if (priceErr != null) {
                throw new IllegalArgumentException(priceErr);
            }
            price = request.price();
        } else if (request.price() != null && (request.price() < 0 || request.price() > OrderLimits.MAX_PRICE)) {
            throw new IllegalArgumentException("price must be between 0 and " + OrderLimits.MAX_PRICE + " ticks");
        }

        CompletableFuture<EngineOutput> future = engineRuntime.gateway().submitOrder(
                clientOrderId, symbol, request.side(), request.type(), price, request.quantity());

        try {
            EngineOutput output = future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
            MatchResult result = output.matchResult();
            if (result.isConflict()) {
                return ResponseEntity.status(HttpStatus.CONFLICT)
                        .body(new ErrorResponse(
                                MatchResult.CLIENT_ORDER_ID_CONFLICT,
                                "clientOrderId '" + clientOrderId + "' was already used with different order parameters"));
            }
            OrderResponse body = OrderResponse.fromMatchResult(result);
            HttpStatus status = switch (result.status()) {
                case ACCEPTED, PARTIALLY_FILLED, FILLED -> HttpStatus.CREATED;
                case CANCELLED, REJECTED -> HttpStatus.OK;
            };
            String encodedId = UriUtils.encodePathSegment(clientOrderId, StandardCharsets.UTF_8);
            return ResponseEntity.status(status)
                    .location(URI.create("/orders/" + encodedId))
                    .body(body);
        } catch (TimeoutException e) {
            String encodedId = UriUtils.encodePathSegment(clientOrderId, StandardCharsets.UTF_8);
            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(new AcceptedTimeoutResponse(
                            "PENDING",
                            "Order accepted into queue; check status endpoint for completion",
                            clientOrderId,
                            null,
                            "/orders/" + encodedId));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ErrorResponse("INTERRUPTED", "Interrupted while waiting for matching result"));
        } catch (ExecutionException e) {
            return handleExecutionException(e);
        }
    }

    @DeleteMapping("/{orderId}")
    public ResponseEntity<?> cancelOrder(@PathVariable long orderId) {
        if (orderId <= 0) {
            throw new IllegalArgumentException("orderId must be > 0");
        }
        CompletableFuture<EngineOutput> future = engineRuntime.gateway().cancelOrder(orderId);
        try {
            EngineOutput output = future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
            CancelResult result = output.cancelResult();
            if (!result.cancelled()) {
                return ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(CancelOrderResponse.from(result));
            }
            return ResponseEntity.ok(CancelOrderResponse.from(result));
        } catch (TimeoutException e) {
            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(new AcceptedTimeoutResponse(
                            "PENDING",
                            "Cancel accepted into queue; check order status endpoint",
                            null,
                            orderId,
                            null));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ErrorResponse("INTERRUPTED", "Interrupted while waiting for cancel result"));
        } catch (ExecutionException e) {
            return handleExecutionException(e);
        }
    }

    @GetMapping("/{clientOrderId}")
    public ResponseEntity<?> getOrder(@PathVariable String clientOrderId) {
        String validated = validateIdentifier(
                clientOrderId, "clientOrderId", OrderLimits.MAX_CLIENT_ORDER_ID_LENGTH);
        OrderStateView view = engineRuntime.readModel().getOrder(validated);
        if (view == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(new ErrorResponse("NOT_FOUND", "Order not found: " + validated));
        }
        return ResponseEntity.ok(OrderResponse.fromOrderState(view));
    }

    private static ResponseEntity<ErrorResponse> handleExecutionException(ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof EngineUnavailableException) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ErrorResponse("ENGINE_UNAVAILABLE", cause.getMessage()));
        }
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(new ErrorResponse("ENGINE_ERROR", cause != null ? cause.getMessage() : e.getMessage()));
    }

    private static String validateIdentifier(String value, String field, int maxLength) {
        String err = OrderLimits.validateIdentifier(value, field, maxLength);
        if (err == null && value.indexOf('/') >= 0 || err == null && value.indexOf('\\') >= 0) {
            err = field + " must not contain '/' or '\\'";
        }
        if (err != null) {
            throw new IllegalArgumentException(err);
        }
        return value.trim();
    }
}
