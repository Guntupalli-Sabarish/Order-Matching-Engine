package com.ome.engine;

import com.ome.core.CancelResult;
import com.ome.core.LevelDelta;
import com.ome.core.MatchResult;
import java.util.List;

public record EngineOutput(
        long seq,
        long timestamp,
        long requestId,
        MatchResult matchResult,
        CancelResult cancelResult,
        List<EngineEvent> events,
        List<LevelDelta> levelDeltas,
        boolean duplicate) {

    public EngineOutput {
        events = events == null ? List.of() : List.copyOf(events);
        levelDeltas = levelDeltas == null ? List.of() : List.copyOf(levelDeltas);
    }

    public boolean isSubmit() {
        return matchResult != null;
    }

    public boolean isCancel() {
        return cancelResult != null;
    }
}
