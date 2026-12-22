package com.ome.api;

import com.ome.core.BookSnapshot;
import com.ome.engine.EngineRuntime;
import java.util.Locale;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/books")
public class BookController {

    private final EngineRuntime engineRuntime;

    public BookController(EngineRuntime engineRuntime) {
        this.engineRuntime = engineRuntime;
    }

    @GetMapping("/{symbol}")
    public ResponseEntity<BookSnapshotResponse> getBook(@PathVariable String symbol) {
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("symbol must be non-blank");
        }
        String normalized = symbol.trim().toUpperCase(Locale.ROOT);
        BookSnapshot snapshot = engineRuntime.readModel().getBookSnapshot(normalized);
        return ResponseEntity.ok(BookSnapshotResponse.from(snapshot));
    }
}
