package edu.harvard.iq.dataverse.arp;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import edu.harvard.iq.dataverse.api.arp.CedarTemplateToDescriboProfileConverter;
import edu.harvard.iq.dataverse.mocks.MockArpService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.ResourceBundle;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Missing Hungarian texts in CEDAR templates are taken from the language pack (dataverse.lang.directory).
 *
 * The test template (geospatial.json) has the English texts as hunLabel/hunDescription, as TsvToCedarTemplate
 * wrote them when the hu bundle was missing. The language pack below translates geographicCoverage and country,
 * but not state.
 */
public class HunTranslationFallbackTest {

    private static final String LANG_DIR_PROPERTY = "dataverse.lang.directory";

    @TempDir
    Path langDir;

    private String originalLangDir;
    private String template;

    @BeforeEach
    public void setUp() throws IOException {
        Files.writeString(langDir.resolve("geospatial.properties"), String.join("\n",
                "metadatablock.displayName=Geospatial Metadata",
                "datasetfieldtype.geographicCoverage.title=Geographic Coverage",
                "datasetfieldtype.country.title=Country / Nation",
                "datasetfieldtype.country.description=The country or nation that the Dataset is about.",
                "datasetfieldtype.state.title=State / Province",
                ""));
        Files.writeString(langDir.resolve("geospatial_hu.properties"), String.join("\n",
                "metadatablock.displayName=Térinformatikai metaadatok",
                "datasetfieldtype.geographicCoverage.title=Földrajzi lefedettség",
                "datasetfieldtype.country.title=Ország / Nemzet",
                "datasetfieldtype.country.description=Az ország, amelyről az adatcsomag szól.",
                ""), java.nio.charset.StandardCharsets.UTF_8);

        originalLangDir = System.getProperty(LANG_DIR_PROPERTY);
        System.setProperty(LANG_DIR_PROPERTY, langDir.toString());
        ResourceBundle.clearCache();

        template = Files.readString(Paths.get("src/test/resources/arp/geospatial.json"));
    }

    @AfterEach
    public void tearDown() {
        if (originalLangDir == null) {
            System.clearProperty(LANG_DIR_PROPERTY);
        } else {
            System.setProperty(LANG_DIR_PROPERTY, originalLangDir);
        }
        ResourceBundle.clearCache();
    }

    @Test
    public void bundleLookupIgnoresEnglishFallback() {
        assertEquals("Ország / Nemzet",
                ArpServiceBean.getHunTranslationFromBundle("geospatial", "datasetfieldtype.country.title"));
        // Only in the English base bundle
        assertNull(ArpServiceBean.getHunTranslationFromBundle("geospatial", "datasetfieldtype.state.title"));
        assertNull(ArpServiceBean.getHunTranslationFromBundle("noSuchBlock", "datasetfieldtype.state.title"));
    }

    @Test
    public void addMissingHunTranslationsFillsFromLanguagePack() {
        JsonObject result = new Gson().fromJson(
                ArpServiceBean.addMissingHunTranslations(template, "geospatial"), JsonObject.class);

        assertEquals("Térinformatikai metaadatok", result.get("hunName").getAsString());
        JsonObject coverage = items(result.getAsJsonObject("properties").getAsJsonObject("geographicCoverage"));
        assertEquals("Földrajzi lefedettség", coverage.get("hunLabel").getAsString());
        JsonObject country = items(coverage.getAsJsonObject("properties").getAsJsonObject("country"));
        assertEquals("Ország / Nemzet", country.get("hunLabel").getAsString());
        assertEquals("Az ország, amelyről az adatcsomag szól.", country.get("hunDescription").getAsString());
        // No translation in the language pack: the template is left as it was
        JsonObject state = items(coverage.getAsJsonObject("properties").getAsJsonObject("state"));
        assertEquals("State / Province", state.get("hunLabel").getAsString());
    }

    @Test
    public void addMissingHunTranslationsKeepsTemplateTranslation() {
        JsonObject templateJson = new Gson().fromJson(template, JsonObject.class);
        JsonObject coverage = items(templateJson.getAsJsonObject("properties").getAsJsonObject("geographicCoverage"));
        JsonObject country = items(coverage.getAsJsonObject("properties").getAsJsonObject("country"));
        country.addProperty("hunLabel", "Ország (sablonból)");

        JsonObject result = new Gson().fromJson(
                ArpServiceBean.addMissingHunTranslations(templateJson.toString(), "geospatial"), JsonObject.class);

        JsonObject resultCountry = items(items(result.getAsJsonObject("properties").getAsJsonObject("geographicCoverage"))
                .getAsJsonObject("properties").getAsJsonObject("country"));
        assertEquals("Ország (sablonból)", resultCountry.get("hunLabel").getAsString());
    }

    @Test
    public void fillMissingHunTranslationsCountsAndIsIdempotent() {
        ArpServiceBean.HunFillResult first = ArpServiceBean.fillMissingHunTranslations(template, "geospatial");
        // hunName, geographicCoverage title, country title and description
        assertEquals(4, first.added());

        ArpServiceBean.HunFillResult second = ArpServiceBean.fillMissingHunTranslations(first.json(), "geospatial");
        assertEquals(0, second.added());
        assertEquals(first.json(), second.json());
    }

    @Test
    public void fillMissingHunTranslationsKeepsNullMembers() {
        // CEDAR rejects a template whose embedded fields lack pav:createdOn etc., also when they are null
        JsonObject templateJson = new Gson().fromJson(template, JsonObject.class);
        JsonObject coverage = items(templateJson.getAsJsonObject("properties").getAsJsonObject("geographicCoverage"));
        JsonObject country = items(coverage.getAsJsonObject("properties").getAsJsonObject("country"));
        country.add("pav:createdOn", com.google.gson.JsonNull.INSTANCE);
        country.add("oslc:modifiedBy", com.google.gson.JsonNull.INSTANCE);

        ArpServiceBean.HunFillResult result = ArpServiceBean.fillMissingHunTranslations(templateJson.toString(), "geospatial");
        JsonObject resultCountry = items(items(new Gson().fromJson(result.json(), JsonObject.class)
                .getAsJsonObject("properties").getAsJsonObject("geographicCoverage"))
                .getAsJsonObject("properties").getAsJsonObject("country"));

        assertTrue(resultCountry.has("pav:createdOn"));
        assertTrue(resultCountry.get("pav:createdOn").isJsonNull());
        assertTrue(resultCountry.has("oslc:modifiedBy"));
    }

    @Test
    public void fillMissingHunTranslationsHandlesStandaloneElement() {
        JsonObject templateJson = new Gson().fromJson(template, JsonObject.class);
        JsonObject element = items(templateJson.getAsJsonObject("properties").getAsJsonObject("geographicCoverage"));

        ArpServiceBean.HunFillResult result = ArpServiceBean.fillMissingHunTranslations(element.toString(), "geospatial");
        JsonObject filled = new Gson().fromJson(result.json(), JsonObject.class);

        assertEquals(3, result.added());
        assertEquals("Földrajzi lefedettség", filled.get("hunLabel").getAsString());
        assertFalse(filled.has("hunName"));
        JsonObject country = items(filled.getAsJsonObject("properties").getAsJsonObject("country"));
        assertEquals("Ország / Nemzet", country.get("hunLabel").getAsString());
    }

    @Test
    public void collectTranslationsKeepsLanguagePackValues() {
        JsonObject templateJson = new Gson().fromJson(template, JsonObject.class);
        JsonObject coverage = items(templateJson.getAsJsonObject("properties").getAsJsonObject("geographicCoverage"));
        items(coverage.getAsJsonObject("properties").getAsJsonObject("city")).addProperty("hunLabel", "Város (sablonból)");

        Map<String, String> hun = new TreeMap<>(Map.of(
                "datasetfieldtype.country.title", "Ország / Nemzet",
                "datasetfieldtype.city.title", "Város",
                "datasetfieldtype.state.title", "Old State (magyarul)"));
        Map<String, String> en = new TreeMap<>();

        ArpServiceBean.collectTranslations(templateJson.toString(), "/properties", hun, en);

        // Template has only the English text: the language pack value stays
        assertEquals("Ország / Nemzet", hun.get("datasetfieldtype.country.title"));
        // A real Hungarian text in the template wins
        assertEquals("Város (sablonból)", hun.get("datasetfieldtype.city.title"));
        // No translation anywhere: placeholder, refreshed from the current English text
        assertEquals("State / Province (magyarul)", hun.get("datasetfieldtype.state.title"));
        assertEquals("Geographic Coverage (magyarul)", hun.get("datasetfieldtype.geographicCoverage.title"));
        assertEquals("Country / Nation", en.get("datasetfieldtype.country.title"));
    }

    @Test
    public void describoProfileUsesLanguagePack() throws IOException {
        String profile = new CedarTemplateToDescriboProfileConverter("hu", new MockArpService()).processCedarTemplate(template);
        Map<String, JsonObject> inputs = inputsByName(new Gson().fromJson(profile, JsonObject.class));

        assertEquals("Földrajzi lefedettség", inputs.get("geographicCoverage").get("label").getAsString());
        assertEquals("Ország / Nemzet", inputs.get("country").get("label").getAsString());
        assertEquals("Az ország, amelyről az adatcsomag szól.", inputs.get("country").get("help").getAsString());
        assertEquals("State / Province (magyarul)", inputs.get("state").get("label").getAsString());
    }

    @Test
    public void describoProfileInEnglishIsUnchanged() throws IOException {
        String profile = new CedarTemplateToDescriboProfileConverter("en", new MockArpService()).processCedarTemplate(template);
        Map<String, JsonObject> inputs = inputsByName(new Gson().fromJson(profile, JsonObject.class));

        assertEquals("Country / Nation", inputs.get("country").get("label").getAsString());
    }

    private static JsonObject items(JsonObject prop) {
        return prop.has("items") ? prop.getAsJsonObject("items") : prop;
    }

    private static Map<String, JsonObject> inputsByName(JsonObject profile) {
        Map<String, JsonObject> inputs = new HashMap<>();
        for (Map.Entry<String, JsonElement> cls : profile.getAsJsonObject("classes").entrySet()) {
            for (JsonElement input : cls.getValue().getAsJsonObject().getAsJsonArray("inputs")) {
                JsonObject inputObj = input.getAsJsonObject();
                inputs.put(inputObj.get("name").getAsString(), inputObj);
            }
        }
        return inputs;
    }
}
