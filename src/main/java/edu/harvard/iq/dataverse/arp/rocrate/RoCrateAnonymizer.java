package edu.harvard.iq.dataverse.arp.rocrate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * Produces an anonymized copy of an RO-Crate for anonymized preview URL users, mirroring what
 * Dataverse does for the dataset page and the JSON API (see SettingsServiceBean.Key.AnonymizedFieldTypeNames).
 * <p>
 * Every property named after an anonymized field type (on any entity) is replaced with the "withheld" text,
 * the contextual entities it referenced are removed, as are entities that became unreachable as a result
 * (e.g. the affiliation organization of a removed author).
 */
public final class RoCrateAnonymizer {

    private static final String ROOT_ID = "./";
    private static final String METADATA_DESCRIPTOR_ID = "ro-crate-metadata.json";

    private RoCrateAnonymizer() {
    }

    public static JsonNode anonymize(JsonNode roCrate, Collection<String> anonymizedFieldNames, String withheldText) {
        JsonNode copy = roCrate.deepCopy();
        if (anonymizedFieldNames == null || anonymizedFieldNames.isEmpty()
                || !(copy.get("@graph") instanceof ArrayNode graph)) {
            return copy;
        }

        Map<String, ObjectNode> entitiesById = indexById(graph);
        Set<String> reachableBefore = reachableIds(entitiesById);

        // Replace anonymized properties and remember what they pointed to
        Set<String> removedIds = new HashSet<>();
        for (JsonNode entity : graph) {
            if (!(entity instanceof ObjectNode objectEntity)) {
                continue;
            }
            for (String fieldName : anonymizedFieldNames) {
                if (objectEntity.has(fieldName)) {
                    collectReferencedIds(objectEntity.get(fieldName), removedIds);
                    objectEntity.put(fieldName, withheldText);
                }
            }
        }
        removedIds.remove(ROOT_ID);
        removedIds.remove(METADATA_DESCRIPTOR_ID);

        // Drop other references to the removed entities, then the entities themselves
        for (JsonNode entity : graph) {
            if (entity instanceof ObjectNode objectEntity) {
                removeReferences(objectEntity, removedIds);
            }
        }
        removeEntities(graph, removedIds);

        // Drop entities that were only reachable through the removed ones
        Set<String> reachableAfter = reachableIds(indexById(graph));
        Set<String> orphaned = new HashSet<>(reachableBefore);
        orphaned.removeAll(reachableAfter);
        removeEntities(graph, orphaned);

        return copy;
    }

    private static Map<String, ObjectNode> indexById(ArrayNode graph) {
        Map<String, ObjectNode> result = new HashMap<>();
        for (JsonNode entity : graph) {
            if (entity instanceof ObjectNode objectEntity && entity.hasNonNull("@id")) {
                result.put(entity.get("@id").asText(), objectEntity);
            }
        }
        return result;
    }

    private static Set<String> reachableIds(Map<String, ObjectNode> entitiesById) {
        Set<String> visited = new HashSet<>();
        Deque<String> queue = new ArrayDeque<>();
        queue.add(ROOT_ID);
        queue.add(METADATA_DESCRIPTOR_ID);
        while (!queue.isEmpty()) {
            String id = queue.poll();
            ObjectNode entity = entitiesById.get(id);
            if (entity == null || !visited.add(id)) {
                continue;
            }
            Set<String> refs = new HashSet<>();
            entity.fields().forEachRemaining(prop -> {
                if (!"@id".equals(prop.getKey())) {
                    collectReferencedIds(prop.getValue(), refs);
                }
            });
            queue.addAll(refs);
        }
        return visited;
    }

    private static void collectReferencedIds(JsonNode value, Set<String> ids) {
        if (value == null) {
            return;
        }
        if (value.isArray()) {
            value.forEach(v -> collectReferencedIds(v, ids));
        } else if (value.isObject()) {
            if (value.hasNonNull("@id")) {
                ids.add(value.get("@id").asText());
            }
            value.fields().forEachRemaining(prop -> {
                if (!"@id".equals(prop.getKey())) {
                    collectReferencedIds(prop.getValue(), ids);
                }
            });
        }
    }

    private static boolean isReferenceTo(JsonNode value, Set<String> ids) {
        return value.isObject() && value.hasNonNull("@id") && ids.contains(value.get("@id").asText());
    }

    private static void removeReferences(ObjectNode entity, Set<String> ids) {
        Iterator<Map.Entry<String, JsonNode>> it = entity.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> prop = it.next();
            if ("@id".equals(prop.getKey())) {
                continue;
            }
            JsonNode value = prop.getValue();
            if (isReferenceTo(value, ids)) {
                it.remove();
            } else if (value.isArray()) {
                ArrayNode array = (ArrayNode) value;
                for (int i = array.size() - 1; i >= 0; i--) {
                    if (isReferenceTo(array.get(i), ids)) {
                        array.remove(i);
                    }
                }
                if (array.isEmpty()) {
                    it.remove();
                }
            }
        }
    }

    private static void removeEntities(ArrayNode graph, Set<String> ids) {
        if (ids.isEmpty()) {
            return;
        }
        for (int i = graph.size() - 1; i >= 0; i--) {
            JsonNode entity = graph.get(i);
            if (entity.hasNonNull("@id") && ids.contains(entity.get("@id").asText())) {
                graph.remove(i);
            }
        }
    }
}
