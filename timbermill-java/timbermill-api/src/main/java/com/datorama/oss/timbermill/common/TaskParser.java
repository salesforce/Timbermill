package com.datorama.oss.timbermill.common;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import org.apache.commons.lang3.tuple.ImmutablePair;

/** Handles plain task IDs and JSON task IDs that carry optional trace context. */
public final class TaskParser {
    private static final Gson GSON = new Gson();

    private TaskParser() {
    }

    public static ImmutablePair<String, JsonElement> getTaskIdContextPair(String id) {
        if (id == null) {
            return null;
        }
        ImmutablePair<String, JsonElement> pair = parseJsonPair(id);
        return pair == null ? ImmutablePair.of(id, null) : pair;
    }

    public static String toString(ImmutablePair<String, ?> pair) {
        return GSON.toJson(pair);
    }

    public static String extractTaskId(String id) {
        ImmutablePair<String, JsonElement> pair = parseJsonPair(id);
        return pair == null ? id : pair.getLeft();
    }

    private static ImmutablePair<String, JsonElement> parseJsonPair(String id) {
        if (id == null || !id.trim().startsWith("{")) {
            return null;
        }
        try {
            JsonObject pair = JsonParser.parseString(id).getAsJsonObject();
            JsonElement taskId = pair.get("left");
            if (taskId != null && taskId.isJsonPrimitive() && taskId.getAsJsonPrimitive().isString()) {
                return ImmutablePair.of(taskId.getAsString(), pair.get("right"));
            }
        } catch (JsonParseException | IllegalStateException ignored) {
            // Keep treating strings outside the task ID envelope format as plain IDs.
        }
        return null;
    }
}
