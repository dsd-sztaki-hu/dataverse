package edu.harvard.iq.dataverse.arp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import edu.harvard.iq.dataverse.arp.rocrate.RoCrateAnonymizer;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

public class RoCrateAnonymizerTest {

    private static final String CRATE = """
            {"@context": ["https://w3id.org/ro/crate/1.1/context"],
             "@graph": [
               {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"}},
               {"@id": "./", "@type": "Dataset", "name": "Title",
                "author": [{"@id": "#author1"}],
                "datasetContact": {"@id": "#contact1"},
                "subject": "Physics",
                "hasPart": [{"@id": "file1.txt"}]},
               {"@id": "#author1", "@type": "author", "name": "Jane Doe", "authorAffiliation": {"@id": "#org1"}},
               {"@id": "#contact1", "@type": "datasetContact", "name": "Jane Doe",
                "datasetContactEmail": "jane@example.org", "related": {"@id": "#author1"}},
               {"@id": "#org1", "@type": "Organization", "name": "Secret Uni"},
               {"@id": "file1.txt", "@type": "File", "name": "file1.txt"},
               {"@id": "#unlinked", "@type": "Thing", "name": "not reachable before either"}
             ]}
            """;

    private Set<String> ids(JsonNode crate) {
        Set<String> result = new HashSet<>();
        crate.get("@graph").forEach(e -> result.add(e.get("@id").asText()));
        return result;
    }

    private JsonNode root(JsonNode crate) {
        for (JsonNode e : crate.get("@graph")) {
            if ("./".equals(e.get("@id").asText())) {
                return e;
            }
        }
        return null;
    }

    @Test
    public void anonymizedFieldsAreWithheldAndTheirEntitiesRemoved() throws Exception {
        JsonNode crate = new ObjectMapper().readTree(CRATE);

        JsonNode result = RoCrateAnonymizer.anonymize(crate, List.of("author", "datasetContact"), "withheld");

        assertEquals("withheld", root(result).get("author").asText());
        assertEquals("withheld", root(result).get("datasetContact").asText());
        assertEquals("Physics", root(result).get("subject").asText());
        assertEquals(Set.of("ro-crate-metadata.json", "./", "file1.txt", "#unlinked"), ids(result));
        assertFalse(result.toString().contains("Jane Doe"));
        assertFalse(result.toString().contains("Secret Uni"));
        // the input is left untouched
        assertTrue(crate.toString().contains("Jane Doe"));
    }

    @Test
    public void referencesFromOtherFieldsToRemovedEntitiesAreDropped() throws Exception {
        JsonNode crate = new ObjectMapper().readTree(CRATE);

        JsonNode result = RoCrateAnonymizer.anonymize(crate, List.of("author"), "withheld");

        // #author1 is removed, so the (non anonymized) contact must not keep a dangling link to it
        assertFalse(ids(result).contains("#author1"));
        assertFalse(ids(result).contains("#org1"));
        assertTrue(ids(result).contains("#contact1"));
        assertFalse(result.toString().contains("#author1"));
    }

    @Test
    public void noAnonymizedFieldsLeavesCrateUnchanged() throws Exception {
        JsonNode crate = new ObjectMapper().readTree(CRATE);

        assertEquals(crate, RoCrateAnonymizer.anonymize(crate, List.of(), "withheld"));
    }
}
