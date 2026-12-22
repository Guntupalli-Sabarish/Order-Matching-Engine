package com.ome.api;

import com.ome.core.CancelResult;
import com.ome.core.MatchResult;
import com.ome.core.OrderStatus;
import com.ome.core.OrderType;
import com.ome.engine.EngineOutput;
import com.ome.engine.EngineRuntime;
import com.ome.engine.OrderStateView;
import java.net.URI;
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
import java.nio.charset.StandardCharsets;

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
        String clientOrderId = validateNonBlank(request.clientOrderId(), "clientOrderId", 128);
        String symbol = validateNonBlank(request.symbol(), "symbol", 32).toUpperCase(Locale.ROOT);
        if (request.side() == null) {
            throw new IllegalArgumentException("side must be BUY or SELL");
        }
        if (request.type() == null) {
            throw new IllegalArgumentException("type must be LIMIT or MARKET");
        }
        if (request.quantity() == null || request.quantity() <= 0) {
            throw new IllegalArgumentException("quantity must be > 0");
        }
        long price = 0L;
        if (request.type() == OrderType.LIMIT) {
            if (request.price() == null || request.price() <= 0) {
                throw new IllegalArgumentException("price must be > 0 ticks for LIMIT orders");
            }
            price = request.price();
        } else if (request.price() != null && request.price() < 0) {
            throw new IllegalArgumentException("price must not be negative");
        }

        CompletableFuture<EngineOutput> future = engineRuntime.gateway().submitOrder(
                clientOrderId, symbol, request.side(), request.type(), price, request.quantity());

        try {
            EngineOutput output = future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
            MatchResult result = output.matchResult();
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
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(new ErrorResponse("ENGINE_ERROR", e.getCause().getMessage()));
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
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(new ErrorResponse("ENGINE_ERROR", e.getCause().getMessage()));
        }
    }

    @GetMapping("/{clientOrderId}")
    public ResponseEntity<?> getOrder(@PathVariable String clientOrderId) {
        if (clientOrderId == null || clientOrderId.isBlank()) {
            throw new IllegalArgumentException("clientOrderId must be non-blank");
        }
        OrderStateView view = engineRuntime.readModel().getOrder(clientOrderId);
        if (view == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(new ErrorResponse("NOT_FOUND", "Order not found: " + clientOrderId));
        }
        return ResponseEntity.ok(OrderResponse.fromOrderState(view));
    }

    private static String validateNonBlank(String value, String field, int maxLength) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must be non-blank");
        }
        String trimmed = value.trim();
        if (trimmed.length() > maxLength) {
            throw new IllegalArgumentException(field + " exceeds max length " + maxLength);
        }
        return trimmed;
    }
}
