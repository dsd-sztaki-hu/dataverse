package edu.harvard.iq.dataverse.arp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import com.google.gson.*;
import edu.harvard.iq.dataverse.*;
import edu.harvard.iq.dataverse.actionlogging.ActionLogRecord;
import edu.harvard.iq.dataverse.actionlogging.ActionLogServiceBean;
import edu.harvard.iq.dataverse.api.DatasetFieldServiceApi;
import edu.harvard.iq.dataverse.api.arp.*;
import edu.harvard.iq.dataverse.api.arp.util.JsonHelper;
import edu.harvard.iq.dataverse.authorization.AuthenticationServiceBean;
import edu.harvard.iq.dataverse.authorization.Permission;
import edu.harvard.iq.dataverse.authorization.users.ApiToken;
import edu.harvard.iq.dataverse.authorization.users.AuthenticatedUser;
import edu.harvard.iq.dataverse.authorization.users.PrivateUrlUser;
import edu.harvard.iq.dataverse.authorization.users.User;
import edu.harvard.iq.dataverse.engine.command.DataverseRequest;
import edu.harvard.iq.dataverse.privateurl.PrivateUrl;
import edu.harvard.iq.dataverse.privateurl.PrivateUrlServiceBean;
import edu.harvard.iq.dataverse.search.SearchFields;
import edu.harvard.iq.dataverse.util.BundleUtil;
import edu.harvard.iq.dataverse.util.FileUtil;
import edu.harvard.iq.dataverse.util.SystemConfig;
import jakarta.ejb.TransactionAttribute;
import jakarta.ejb.TransactionAttributeType;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;

import jakarta.ejb.EJB;
import jakarta.ejb.Stateless;
import jakarta.inject.Named;
import edu.harvard.iq.dataverse.util.json.JsonUtil;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObjectBuilder;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.IOException;
import java.io.InputStream;
import jakarta.persistence.Cache;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import java.io.*;
import java.lang.reflect.Field;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyManagementException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static edu.harvard.iq.dataverse.api.arp.util.JsonHelper.*;
import static edu.harvard.iq.dataverse.api.arp.util.JsonHelper.getJsonObject;
import static java.net.http.HttpResponse.BodyHandlers.ofString;

@Stateless
@Named
public class ArpServiceBean implements java.io.Serializable {
    private static final Logger logger = Logger.getLogger(ArpServiceBean.class.getCanonicalName());
    /** One CEDAR template download can be large. Wait long enough for a slow link. */
    private static final Duration CEDAR_HTTP_TIMEOUT = Duration.ofMinutes(3);

    @EJB
    protected MetadataBlockServiceBean metadataBlockSvc;

    @EJB
    MetadataBlockServiceBean metadataBlockService;

    @EJB
    ControlledVocabularyValueServiceBean controlledVocabularyValueService;

    @EJB
    DatasetFieldServiceApiBean datasetFieldServiceApi;

    @EJB
    DatasetFieldServiceBean datasetFieldService;

    @EJB
    DataverseServiceBean dataverseService;

    @EJB
    ArpMetadataBlockServiceBean arpMetadataBlockServiceBean;

    @EJB
    protected ActionLogServiceBean actionLogSvc;

    @EJB
    protected ArpConfig arpConfig;

    @EJB
    SystemConfig systemConfig;

    @EJB
    AuthenticationServiceBean authService;

    @EJB
    PrivateUrlServiceBean privateUrlService;

    @EJB
    PermissionServiceBean  permissionService;

    @PersistenceContext(unitName = "VDCNet-ejbPU")
    private EntityManager em;

    public static String RO_CRATE_METADATA_JSON_NAME = "ro-crate-metadata.json";
    public static String RO_CRATE_PREVIEW_HTML_NAME = "ro-crate-preview.html";
    public static String RO_CRATE_EXTRAS_JSON_NAME = "ro-crate-extras.json";

    private static JsonObject fileClassHu;
    private static JsonObject fileClassEn;

    static {
        fileClassHu = loadJsonFromResource("arp/fileClass.hu.json");
        fileClassEn = loadJsonFromResource("arp/fileClass.en.json");
        System.setProperty("jdk.httpclient.HttpClient.log", "requests,responses,headers,body");
    }

    public static String generateNamedUuid(String name) {
        return UUID.nameUUIDFromBytes(name.getBytes(StandardCharsets.UTF_8)).toString();
    }

    public static JsonObject loadJsonFromResource(String resourcePath) {
        InputStream inputStream = ArpConfig.class.getClassLoader().getResourceAsStream(resourcePath);

        if (inputStream == null) {
            throw new RuntimeException("Resource not found: " + resourcePath);
        }

        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, "UTF-8"))) {
            Gson gson = new Gson();
            return gson.fromJson(reader, JsonObject.class);
        } catch (IOException e) {
            e.printStackTrace();
            throw new RuntimeException("Error reading JSON resource: " + resourcePath, e);
        }
    }

    /**
     * Get the CEDAR template json for the given MDB from the associated MetadatablockArp record, ie. the
     * CEDAR representation of the MDB as we've last seen it during an export from CEDAR to DV.
     * @param mdbName
     * @return
     */
    public JsonObject getCedarTemplateForMdb(String mdbName) {
        var mdb = metadataBlockService.findByName(mdbName);
        if (mdb == null) {
            return null;
        }
        var mdbArp = arpMetadataBlockServiceBean.findMetadataBlockArpForMetadataBlock(mdb);
        if (mdbArp == null) {
            return null;
        }
        JsonObject cedarTemplate = new Gson().fromJson(mdbArp.getCedarDefinition(), JsonObject.class);
        return cedarTemplate;
    }

    public String exportMdbAsTsv(String mdbName) throws JsonProcessingException {
        MetadataBlock mdb = metadataBlockService.findByName(mdbName);

        CsvSchema mdbSchema = CsvSchema.builder()
                .addColumn("#metadataBlock")
                .addColumn("name")
                .addColumn("dataverseAlias")
                .addColumn("displayName")
                .addColumn("blockURI")
                .build()
                .withHeader()
                .withColumnSeparator('\t')
                .withoutQuoteChar()
                .withoutEscapeChar();

        StringJoiner mdbRow = new StringJoiner("\t");
        mdbRow.add("");
        mdbRow.add(mdb.getName() != null ? mdb.getName() : "");
//      TODO: handle dataverseAlias?
        mdbRow.add("");
        mdbRow.add(mdb.getDisplayName());
        mdbRow.add(mdb.getNamespaceUri());

        CsvSchema datasetFieldSchema = CsvSchema.builder()
                .addColumn("#datasetField")
                .addColumn("name")
                .addColumn("title")
                .addColumn("description")
                .addColumn("watermark")
                .addColumn("fieldType")
                .addColumn("displayOrder")
                .addColumn("displayFormat")
                .addColumn("advancedSearchField")
                .addColumn("allowControlledVocabulary")
                .addColumn("allowmultiples")
                .addColumn("facetable")
                .addColumn("displayoncreate")
                .addColumn("required")
                .addColumn("parent")
                .addColumn("metadatablock_id")
                .addColumn("termURI")
                .build()
                .withHeader()
                .withColumnSeparator('\t')
                .withoutQuoteChar()
                .withoutEscapeChar();

        CsvSchema controlledVocabularySchema = CsvSchema.builder()
                .addColumn("#controlledVocabulary")
                .addColumn("DatasetField")
                .addColumn("Value")
                .addColumn("identifier")
                .addColumn("displayOrder")
                .build()
                .withHeader()
                .withColumnSeparator('\t')
                .withoutQuoteChar()
                .withoutEscapeChar();

        StringJoiner dsfRows = new StringJoiner("\n");
        StringJoiner cvRows = new StringJoiner("\n");
        mdb.getDatasetFieldTypes().forEach(dsf -> {
            StringJoiner dsfRowValues = new StringJoiner("\t");
            dsfRowValues.add("");
            dsfRowValues.add(dsf.getName());
            dsfRowValues.add(dsf.getTitle());
            dsfRowValues.add(dsf.getDescription());
            dsfRowValues.add(dsf.getWatermark());
            dsfRowValues.add(String.valueOf(dsf.getFieldType()));
            dsfRowValues.add(String.valueOf(dsf.getDisplayOrder()));
            dsfRowValues.add(dsf.getDisplayFormat());
            dsfRowValues.add(String.valueOf(dsf.isAdvancedSearchFieldType()));
            dsfRowValues.add(String.valueOf(dsf.isAllowControlledVocabulary()));
            dsfRowValues.add(String.valueOf(dsf.isAllowMultiples()));
            dsfRowValues.add(String.valueOf(dsf.isFacetable()));
            dsfRowValues.add(String.valueOf(dsf.isDisplayOnCreate()));
            dsfRowValues.add(String.valueOf(dsf.isRequired()));
            dsfRowValues.add(dsf.getParentDatasetFieldType() != null ? dsf.getParentDatasetFieldType().getName() : "");
            dsfRowValues.add(mdb.getName());
            dsfRowValues.add(dsf.getUri());
            dsfRows.add(dsfRowValues.toString().replace("null", ""));

            controlledVocabularyValueService.findByDatasetFieldTypeId(dsf.getId()).forEach(cvv -> {
                StringJoiner cvRowValues = new StringJoiner("\t");
                cvRowValues.add("");
                cvRowValues.add(dsf.getName());
                cvRowValues.add(cvv.getStrValue());
                cvRowValues.add(cvv.getIdentifier());
                cvRowValues.add(String.valueOf(cvv.getDisplayOrder()));
                cvRows.add(cvRowValues.toString().replace("null", ""));
            });
        });

        CsvMapper mapper = new CsvMapper();
        String metadataBlocks = mapper.writer(mdbSchema).writeValueAsString(mdbRow.toString().replace("null", "")).strip();
        String datasetFieldValues = mapper.writer(datasetFieldSchema).writeValueAsString(dsfRows.toString()).stripTrailing();
        String controlledVocabularyValues = mapper.writer(controlledVocabularySchema).writeValueAsString(cvRows.toString()).stripTrailing();

        return metadataBlocks + "\n" + datasetFieldValues + "\n" + controlledVocabularyValues;
    }

    public JsonObject tsvToCedarTemplate(String tsv, JsonObject existingTemplate) throws JsonProcessingException {
        return tsvToCedarTemplate(tsv, true, existingTemplate);
    }

    /**
     * Convert the given tsv to a CEDAR template optionally using existingTemplate as the base of the
     * generated final CEDAR template. By providing an existingTemplate we can keep CEDAR specific values
     * that are not represented in an MDB while also being able to set MDB specific value on the
     * CEDAR template. For example, if a name is updated in MDB and we want to sync it back to CEDAR
     * we can take the MDB's CEDAR template representation in MetadatablockArp as the existingTemplate
     * and apply what we currently have in MDB (ie. including an updated name).
     *
     * @param tsv
     * @param convertDotToColon
     * @param existingTemplate
     * @return
     * @throws JsonProcessingException
     */
    public JsonObject tsvToCedarTemplate(String tsv, boolean convertDotToColon, JsonObject existingTemplate) throws JsonProcessingException {
        return tsvToCedarTemplate(tsv, convertDotToColon, existingTemplate, false);
    }

    public JsonObject tsvToCedarTemplate(String tsv, boolean convertDotToColon, JsonObject existingTemplate, boolean forceNamespaceUri) throws JsonProcessingException {
        var converter = new TsvToCedarTemplate(tsv, convertDotToColon, existingTemplate, forceNamespaceUri);
        return converter.convert();
    }

    private static boolean isURLEncoded(String param) {
        Pattern urlencodedPattern = Pattern.compile("%[0-9a-fA-F]{2}");
        return urlencodedPattern.matcher(param).find();
    }

    public static String encodeURLParameter(String urlParam) throws UnsupportedEncodingException
    {
        if (isURLEncoded(urlParam)) {
            return urlParam;
        } else {
            return URLEncoder.encode(urlParam, "UTF-8");
        }
    }

    public static String decodeURLParameter(String urlParam) throws UnsupportedEncodingException
    {
        if (!isURLEncoded(urlParam)) {
            return urlParam;
        } else {
            return URLDecoder.decode(urlParam, "UTF-8");
        }
    }



    private String checkOrCreateFolder(String parentFolderId, String folderName, String apiKey, String cedarDomain, HttpClient client) throws Exception {
        String decodedParentFolderId = decodeURLParameter(parentFolderId);
        String encodedFolderId = encodeURLParameter(parentFolderId);
        String url = "https://resource." + cedarDomain + "/folders/" + encodedFolderId +
                "/contents?limit=100&offset=0&publication_status=all&resource_types=template,folder&sort=name&version=all";

        HttpRequest listFolderRequest = HttpRequest.newBuilder()
                .uri(new URI(url))
                .header("Authorization", "apiKey " + apiKey)
                .build();
        String folderJson = client.send(listFolderRequest, ofString()).body();

        AtomicReference<String> folderId = new AtomicReference<>("");
        JsonNode rootNode = new ObjectMapper().readTree(folderJson);
        if (rootNode.get("errorMessage") != null) {
            throw new Exception("Error received from CEDAR: "+folderJson);
        }
        JsonNode listFolderResources = rootNode.get("resources");
        listFolderResources.forEach(resource -> {if (resource.get("resourceType").asText().equals("folder") && resource.get("schema:name").asText().equals(folderName)) {
            folderId.set(resource.get("@id").textValue());
        }
        });

        if (folderId.get().equals("")) {
            folderId.set(createFolder(folderName, folderName + " description", decodedParentFolderId, cedarDomain, apiKey, client));
        }

        return folderId.get();
    }

    /**
     * Lists a hosted CEDAR folder, walks its direct child folders, and imports
     * the template version whose {@code pav:version} matches this Dataverse
     * installation. Starts at the latest resource in the public folder and follows
     * {@code pav:derivedFrom} until that version is found. ARP workflows always
     * set that link on the new resource. Trailing {@code .0} parts are ignored,
     * so CEDAR {@code 6.10.0} matches an installation that reports {@code 6.10}.
     * Templates that sit directly in the parent folder are ignored.
     * Per-template failures are recorded in the result; parent listing errors throw.
     */
    public JsonObjectBuilder importTemplatesFromCedarFolder(String folderId, String dvIdtf, String cedarDomain, String apiKey) throws Exception {
        if (folderId == null || folderId.isBlank()) {
            throw new IllegalArgumentException("folderId is required");
        }
        if (dvIdtf == null || dvIdtf.isBlank()) {
            dvIdtf = "root";
        }
        if (cedarDomain == null || cedarDomain.isBlank()) {
            cedarDomain = arpConfig.get("arp.cedar.domain");
        }
        if (apiKey == null || apiKey.isBlank()) {
            apiKey = arpConfig.get("arp.cedar.proxyApiKey");
        } else {
            apiKey = ArpConfig.normalizeCedarApiKey(apiKey);
        }
        if (cedarDomain == null || cedarDomain.isBlank()) {
            throw new IllegalArgumentException("CEDAR domain is not set (arp.cedar.domain)");
        }
        if (apiKey == null || apiKey.isBlank()) {
            throw new IllegalArgumentException("CEDAR API key is not set (arp.cedar.proxyApiKey)");
        }
        assertFolderMatchesCedarDomain(folderId, cedarDomain);

        String installationVersion = systemConfig == null ? null : systemConfig.getVersion();
        if (installationVersion == null || installationVersion.isBlank()) {
            throw new IllegalArgumentException("Dataverse version is not set");
        }
        final String resolvedCedarDomain = cedarDomain;
        final String resolvedApiKey = apiKey;

        HttpClient client = getUnsafeHttpClient();
        ObjectMapper mapper = new ObjectMapper();
        JsonArrayBuilder templatesJson = JsonUtil.createArrayBuilder();
        int imported = 0;
        int failed = 0;
        int childFolderCount = 0;

        logger.info("Listing child folders of CEDAR folder " + folderId + " for Dataverse " + installationVersion);
        List<JsonNode> parentContents = listCedarFolderContents(client, folderId, cedarDomain, apiKey);

        for (JsonNode resource : parentContents) {
            if (!"folder".equals(nodeText(resource, "resourceType"))) {
                continue;
            }
            childFolderCount++;
            String childFolderId = nodeText(resource, "@id");
            String childFolderName = nodeText(resource, "schema:name");
            logger.info("Listing templates in child folder '" + childFolderName + "' (" + childFolderId + ")");

            List<JsonNode> childContents;
            try {
                childContents = listCedarFolderContents(client, childFolderId, cedarDomain, apiKey);
            } catch (Exception e) {
                logger.log(Level.SEVERE, "Failed to list child folder " + childFolderId, e);
                failed++;
                templatesJson.add(JsonUtil.createObjectBuilder()
                        .add("folderId", childFolderId)
                        .add("folderName", childFolderName)
                        .add("status", "failed")
                        .add("error", exceptionMessage(e)));
                continue;
            }

            for (JsonNode childResource : childContents) {
                if (!"template".equals(nodeText(childResource, "resourceType"))) {
                    continue;
                }
                String templateId = nodeText(childResource, "@id");
                String templateName = nodeText(childResource, "schema:name");
                logger.info("Selecting CEDAR template " + templateId + " (" + templateName + ") for Dataverse " + installationVersion);
                try {
                    String latestJson = fetchCedarTemplate(client, templateId, resolvedCedarDomain, resolvedApiKey);
                    CedarTemplateVersionSelector.Selection selection = CedarTemplateVersionSelector.select(
                            latestJson,
                            installationVersion,
                            previousId -> fetchCedarTemplate(client, previousId, resolvedCedarDomain, resolvedApiKey));
                    logger.info("Importing CEDAR template " + selection.selectedId() + " pav:version " + selection.version()
                            + " (" + templateName + ") into dataverse " + dvIdtf);
                    List<ControlledVocabularyPruner.Result> prunedVocabularies = new ArrayList<>();
                    String metadataBlockName = importCedarTemplateIntoDataverse(dvIdtf, selection.templateJson(), prunedVocabularies);
                    imported++;
                    JsonObjectBuilder entry = JsonUtil.createObjectBuilder()
                            .add("id", templateId)
                            .add("selectedId", selection.selectedId())
                            .add("pav:version", selection.version())
                            .add("name", templateName)
                            .add("folderId", childFolderId)
                            .add("status", "imported");
                    if (metadataBlockName != null) {
                        entry.add("metadataBlock", metadataBlockName);
                    }
                    JsonArrayBuilder vocabulariesJson = JsonUtil.createArrayBuilder();
                    prunedVocabularies.stream()
                            .filter(ControlledVocabularyPruner.Result::changedAnything)
                            .forEach(result -> vocabulariesJson.add(result.toJson()));
                    entry.add("controlledVocabulary", vocabulariesJson);
                    templatesJson.add(entry);
                } catch (Exception e) {
                    logger.log(Level.SEVERE, "Failed to import CEDAR template " + templateId, e);
                    failed++;
                    templatesJson.add(JsonUtil.createObjectBuilder()
                            .add("id", templateId)
                            .add("name", templateName)
                            .add("folderId", childFolderId)
                            .add("status", "failed")
                            .add("error", exceptionMessage(e)));
                }
            }
        }

        logger.info("CEDAR folder import complete: childFolders=" + childFolderCount + " imported=" + imported + " failed=" + failed
                + " installationVersion=" + installationVersion);
        return JsonUtil.createObjectBuilder()
                .add("folderId", folderId)
                .add("dvIdtf", dvIdtf)
                .add("installationVersion", installationVersion)
                .add("childFolders", childFolderCount)
                .add("imported", imported)
                .add("failed", failed)
                .add("templates", templatesJson);
    }

    private List<JsonNode> listCedarFolderContents(HttpClient client, String folderId, String cedarDomain, String apiKey) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        List<JsonNode> all = new ArrayList<>();
        int offset = 0;
        int limit = 100;
        while (true) {
            String encodedFolderId = encodeURLParameter(folderId);
            String url = "https://resource." + cedarDomain + "/folders/" + encodedFolderId
                    + "/contents?limit=" + limit + "&offset=" + offset
                    + "&publication_status=all&resource_types=template,folder&sort=name&version=latest";
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(url))
                    .timeout(CEDAR_HTTP_TIMEOUT)
                    .header("Authorization", "apiKey " + apiKey)
                    .header("Accept", "application/json")
                    .GET()
                    .build();
            HttpResponse<String> response = client.send(request, ofString());
            if (response.statusCode() != 200) {
                throw new Exception("CEDAR folder listing failed (" + response.statusCode() + ") for " + folderId + ": "
                        + summarizeCedarError(response.body()));
            }
            JsonNode root = mapper.readTree(response.body());
            if (root.get("errorMessage") != null && !root.get("errorMessage").isNull()) {
                throw new Exception("Error received from CEDAR: " + response.body());
            }
            JsonNode resources = root.get("resources");
            if (resources == null || !resources.isArray() || resources.size() == 0) {
                break;
            }
            for (JsonNode resource : resources) {
                all.add(resource);
            }
            offset += resources.size();
            int totalCount = root.path("totalCount").asInt(0);
            if (totalCount > 0 && offset >= totalCount) {
                break;
            }
            if (resources.size() < limit) {
                break;
            }
        }
        return all;
    }

    private String fetchCedarTemplate(HttpClient client, String templateId, String cedarDomain, String apiKey) throws Exception {
        String encoded = encodeURLParameter(templateId);
        String url = "https://resource." + cedarDomain + "/templates/" + encoded;
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(url))
                .timeout(CEDAR_HTTP_TIMEOUT)
                .header("Authorization", "apiKey " + apiKey)
                .header("Accept", "application/json")
                .GET()
                .build();
        HttpResponse<String> response = client.send(request, ofString());
        if (response.statusCode() != 200) {
            throw new Exception("Failed to fetch CEDAR template " + templateId + " (" + response.statusCode() + "): " + response.body());
        }
        return response.body();
    }

    private HttpResponse<String> fetchCedarTemplateDetails(HttpClient client, String templateId, String cedarDomain, String apiKey) throws Exception {
        String encoded = encodeURLParameter(templateId);
        String url = "https://resource." + cedarDomain + "/templates/" + encoded + "/details";
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(url))
                .timeout(CEDAR_HTTP_TIMEOUT)
                .header("Authorization", "apiKey " + apiKey)
                .header("Accept", "application/json")
                .GET()
                .build();
        return client.send(request, ofString());
    }

    public String fetchCedarTemplateJson(String templateId) throws Exception {
        String cedarDomain = arpConfig.get("arp.cedar.domain");
        String apiKey = arpConfig.get("arp.cedar.proxyApiKey");
        if (cedarDomain == null || cedarDomain.isBlank()) {
            throw new IllegalArgumentException("CEDAR domain is not set (arp.cedar.domain)");
        }
        if (apiKey == null || apiKey.isBlank()) {
            throw new IllegalArgumentException("CEDAR API key is not set (arp.cedar.proxyApiKey)");
        }
        return fetchCedarTemplate(getUnsafeHttpClient(), templateId, cedarDomain, apiKey);
    }

    /**
     * Compare this metadata block's stored CEDAR {@code pav:lastUpdatedOn} with
     * {@code GET /templates/{id}/details}. Failures are logged and returned as
     * {@link CedarTemplateSyncStatus#ERROR} so the General Information tab still renders.
     */
    public CedarTemplateSyncResult checkTemplateSyncStatus(MetadataBlock mdb) {
        if (mdb == null || mdb.getId() == null) {
            return CedarTemplateSyncResult.none();
        }
        try {
            MetadataBlockArp mdbArp = arpMetadataBlockServiceBean.findMetadataBlockArpForMetadataBlockById(mdb.getId());
            if (mdbArp == null || mdbArp.getCedarDefinition() == null || mdbArp.getCedarDefinition().isBlank()) {
                return CedarTemplateSyncResult.none();
            }
            JsonNode root;
            try {
                root = new ObjectMapper().readTree(mdbArp.getCedarDefinition());
            } catch (Exception e) {
                logger.log(Level.WARNING, "Invalid cedarDefinition for metadata block " + mdb.getName(), e);
                return CedarTemplateSyncResult.error(BundleUtil.getStringFromBundle("dataverse.arpSync.error.invalidStored"));
            }
            String templateId = nodeText(root, "@id");
            if (templateId.isEmpty()) {
                return CedarTemplateSyncResult.none();
            }
            String storedLastUpdatedOn = nodeText(root, "pav:lastUpdatedOn");
            String cedarDomain = arpConfig.get("arp.cedar.domain");
            String apiKey = arpConfig.get("arp.cedar.proxyApiKey");
            if (cedarDomain == null || cedarDomain.isBlank()) {
                throw new IllegalArgumentException("CEDAR domain is not set (arp.cedar.domain)");
            }
            if (apiKey == null || apiKey.isBlank()) {
                throw new IllegalArgumentException("CEDAR API key is not set (arp.cedar.proxyApiKey)");
            }
            HttpResponse<String> response = fetchCedarTemplateDetails(getUnsafeHttpClient(), templateId, cedarDomain, apiKey);
            if (response.statusCode() != 200) {
                logger.log(Level.WARNING, "CEDAR template details for metadata block " + mdb.getName()
                        + " returned HTTP " + response.statusCode());
                return CedarTemplateSyncResult.error(CedarTemplateSyncResult.messageForHttpStatus(response.statusCode()));
            }
            String body = response.body();
            JsonNode details = (body == null || body.isBlank()) ? null : new ObjectMapper().readTree(body);
            if (isEmptyCedarDetails(body, details)) {
                logger.log(Level.WARNING, "CEDAR template details for metadata block " + mdb.getName()
                        + " returned HTTP 200 with no template object");
                return CedarTemplateSyncResult.error(BundleUtil.getStringFromBundle("dataverse.arpSync.error.unavailable"));
            }
            String cedarLastUpdatedOn = nodeText(details, "pav:lastUpdatedOn");
            if (cedarLastUpdatedOn.isEmpty()) {
                return CedarTemplateSyncResult.error(BundleUtil.getStringFromBundle("dataverse.arpSync.error.missingTimestamp"));
            }
            CedarTemplateSyncStatus status = CedarTemplateSyncStatus.compareLastUpdatedOn(
                    storedLastUpdatedOn.isEmpty() ? null : storedLastUpdatedOn,
                    cedarLastUpdatedOn);
            if (status == CedarTemplateSyncStatus.ERROR) {
                return CedarTemplateSyncResult.error(BundleUtil.getStringFromBundle("dataverse.arpSync.error.invalidTimestamp"));
            }
            return CedarTemplateSyncResult.of(status);
        } catch (Exception e) {
            logger.log(Level.WARNING, "Failed to check CEDAR sync status for metadata block "
                    + mdb.getName(), e);
            return CedarTemplateSyncResult.error(CedarTemplateSyncResult.describeException(e));
        }
    }

    /**
     * Same persist path as arp-setup {@code importTemplatesFromCedarFolder}:
     * load the template into the Dataverse database, then enable the metadata
     * block (Solr) once the row is visible.
     *
     * @return {@code schema:identifier} of the imported metadata block, or null
     */
    String importCedarTemplateIntoDataverse(String dvIdtf, String templateJson) throws Exception {
        return importCedarTemplateIntoDataverse(dvIdtf, templateJson, new ArrayList<>());
    }

    /**
     * Same as {@link #importCedarTemplateIntoDataverse(String, String)}, and adds to prunedVocabularies
     * what was removed from the controlled vocabularies.
     */
    String importCedarTemplateIntoDataverse(String dvIdtf, String templateJson,
                                            List<ControlledVocabularyPruner.Result> prunedVocabularies) throws Exception {
        createOrUpdateMdbFromCedarTemplate(dvIdtf, templateJson, false, prunedVocabularies);
        JsonNode identifierNode = new ObjectMapper().readTree(templateJson).get("schema:identifier");
        String metadataBlockName = identifierNode == null || identifierNode.isNull() ? null : identifierNode.textValue();
        if (metadataBlockName != null && !metadataBlockName.isBlank()) {
            updateMetadataBlockInNewTransaction(dvIdtf, metadataBlockName);
        }
        return metadataBlockName;
    }

    /**
     * Look up the metadata block by database id, fetch its latest CEDAR template,
     * and re-import it the same way arp-setup does.
     *
     * @return metadata block name ({@code schema:identifier}) of the updated template
     */
    public String updateMdbFromLatestCedarTemplate(String dvAlias, Long mdbId) throws Exception {
        if (mdbId == null) {
            throw new IllegalArgumentException("Metadata block id is required");
        }
        MetadataBlock mdb = metadataBlockService.findById(mdbId);
        if (mdb == null) {
            throw new IllegalArgumentException("Metadata block not found: " + mdbId);
        }
        MetadataBlockArp mdbArp = arpMetadataBlockServiceBean.findMetadataBlockArpForMetadataBlockById(mdbId);
        if (mdbArp == null || mdbArp.getCedarDefinition() == null || mdbArp.getCedarDefinition().isBlank()) {
            throw new IllegalArgumentException("Metadata block has no CEDAR template: " + mdb.getName());
        }
        JsonNode stored;
        try {
            stored = new ObjectMapper().readTree(mdbArp.getCedarDefinition());
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid cedarDefinition for metadata block: " + mdb.getName(), e);
        }
        String templateId = nodeText(stored, "@id");
        if (templateId.isEmpty()) {
            throw new IllegalArgumentException("Metadata block has no CEDAR template id: " + mdb.getName());
        }
        String templateJson = fetchCedarTemplateJson(templateId);
        String metadataBlockName = importCedarTemplateIntoDataverse(dvAlias, templateJson);
        return metadataBlockName != null && !metadataBlockName.isBlank() ? metadataBlockName : mdb.getName();
    }

    private static String nodeText(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? "" : value.asText();
    }

    /**
     * CEDAR may return HTTP 200 with an empty body or empty JSON when the template
     * is gone. Treat that as unavailable rather than a missing timestamp.
     */
    static boolean isEmptyCedarDetails(String body, JsonNode details) {
        if (body == null || body.isBlank()) {
            return true;
        }
        if (details == null || details.isNull() || details.isMissingNode()) {
            return true;
        }
        if (details.isArray()) {
            return details.isEmpty();
        }
        if (details.isObject()) {
            return details.isEmpty();
        }
        return details.isTextual() && details.asText().isBlank();
    }

    private static String exceptionMessage(Exception e) {
        return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    }

    /**
     * Hosted compose talks to schema.researchdata.hu. A repo.arp.orgx folder URL
     * is from local dockerized CEDAR and will not resolve on the hosted registry.
     */
    static void assertFolderMatchesCedarDomain(String folderId, String cedarDomain) {
        if (folderId == null || cedarDomain == null || !folderId.startsWith("http")) {
            return;
        }
        URI folderUri;
        try {
            folderUri = URI.create(folderId);
        } catch (IllegalArgumentException e) {
            return;
        }
        String host = folderUri.getHost();
        if (host == null) {
            return;
        }
        String expectedRepo = "repo." + cedarDomain;
        String expectedResource = "resource." + cedarDomain;
        boolean cedarHost = host.startsWith("repo.") || host.startsWith("resource.");
        if (cedarHost && !host.equalsIgnoreCase(expectedRepo) && !host.equalsIgnoreCase(expectedResource)) {
            throw new IllegalArgumentException("folderId host '" + host + "' does not match arp.cedar.domain '"
                    + cedarDomain + "'. Use a folder from https://" + expectedRepo + "/folders/<uuid> "
                    + "(not a local *.arp.orgx URL).");
        }
    }

    /**
     * AROMA builds CEDAR URLs from its own baked-in domain (often {@code arp.orgx}).
     * Rewrite {@code resource.*} and {@code repo.*} hosts to {@code arp.cedar.domain}
     * so the resource proxy talks to the configured registry.
     */
    public static String rewriteCedarUrlToDomain(String cedarUrl, String cedarDomain) {
        if (cedarUrl == null || cedarDomain == null || cedarDomain.isBlank()) {
            return cedarUrl;
        }
        URI uri;
        try {
            uri = URI.create(cedarUrl);
        } catch (IllegalArgumentException e) {
            return cedarUrl;
        }
        String host = uri.getHost();
        if (host == null || !host.startsWith("resource.")) {
            return cedarUrl;
        }
        String expectedHost = "resource." + cedarDomain;
        if (host.equalsIgnoreCase(expectedHost)) {
            return cedarUrl;
        }
        String oldDomain = host.substring("resource.".length());
        if (oldDomain.isEmpty()) {
            return cedarUrl;
        }
        return cedarUrl
                .replace("resource." + oldDomain, expectedHost)
                .replace("repo." + oldDomain, "repo." + cedarDomain);
    }

    static String summarizeCedarError(String body) {
        if (body == null || body.isBlank()) {
            return "(empty body)";
        }
        try {
            JsonNode n = new ObjectMapper().readTree(body);
            String msg = n.path("message").asText("");
            String key = n.path("errorKey").asText("");
            String nested = n.path("originalException").path("errorPack").path("message").asText("");
            if (!msg.isEmpty() && !nested.isEmpty() && !nested.equals(msg)) {
                return (key.isEmpty() ? msg : key + ": " + msg) + " (" + nested + ")";
            }
            if (!msg.isEmpty()) {
                return key.isEmpty() ? msg : key + ": " + msg;
            }
        } catch (Exception ignored) {
            // fall through to a truncated raw body
        }
        return body.length() > 300 ? body.substring(0, 300) + "..." : body;
    }

    public String createFolder(String name, String description, String parentFolderId, String cedarDomain, String apiKey, HttpClient client) throws Exception {
        String url = "https://resource." + cedarDomain + "/folders";
        Map<String, Object> data = new HashMap<>();
        data.put("folderId", parentFolderId);
        data.put("name", name);
        data.put("description", description);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .POST(HttpRequest.BodyPublishers.ofString(new ObjectMapper().writeValueAsString(data)))
                .header("Authorization", "apiKey " + apiKey)
                .header("Content-Type", "application/json")
                .build();
        HttpResponse<String> createFolderResponse = client.send(request, ofString());
        if (createFolderResponse.statusCode() != 201) {
            throw new Exception("An error occurred during creating new folder: " + name);
        }
        return new ObjectMapper().readTree(createFolderResponse.body()).get("@id").textValue();
    }

    public String exportTemplateToCedar(JsonNode cedarTemplate, String cedarUuid, ExportToCedarParams cedarParams) throws Exception {
        //TODO: uncomment the line below and delete the UnsafeHttpClient, that is for testing purposes only, until we have working CEDAR certs
        // HttpClient client = HttpClient.newHttpClient();
        HttpClient client = getUnsafeHttpClient();
        String templateName = cedarTemplate.get("schema:name").textValue();
        String parentFolderId = cedarParams.folderId;
        String apiKey = cedarParams.apiKey;
        String cedarDomain = cedarParams.cedarDomain;
        String templateFolderId = checkOrCreateFolder(parentFolderId, templateName, apiKey, cedarDomain, client);
        return uploadTemplate(cedarTemplate, cedarUuid, cedarParams, templateFolderId, client);
    }

    private String uploadTemplate(JsonNode cedarTemplate, String cedarUuid, ExportToCedarParams cedarParams, String templateFolderId, HttpClient client) throws Exception {
        String encodedFolderId = URLEncoder.encode(templateFolderId, StandardCharsets.UTF_8);
        String cedarDomain = cedarParams.cedarDomain;
        String cedarId = "https://repo." + cedarDomain + "/templates/" + cedarUuid;
        String cedarIdEncoded = URLEncoder.encode(cedarId);
        String resUrl = "https://resource." + cedarDomain + "/templates/"+cedarIdEncoded;

        HttpRequest getTemplateRequest = HttpRequest.newBuilder()
                .uri(new URI(resUrl))
                .headers("Authorization", "apiKey " + cedarParams.apiKey, "Content-Type", "application/json", "Accept", "application/json")
                .GET()
                .build();
        HttpResponse<String> templateExistsResponse = client.send(getTemplateRequest, ofString());

        // Set the id that we also use in the PUT URL
        ((ObjectNode)cedarTemplate).put("@id", cedarId);

        // If already exists, update it
        if (templateExistsResponse.statusCode() == 200) {
            // TODO! Need to handle existing element vs newly created
            // Update the template with the uploaded elements, to have their real @id
            List<JsonNode> elements = exportElements(cedarTemplate, cedarParams, templateFolderId, client, false);
            elements.forEach(element -> {
                ObjectNode properties = (ObjectNode) cedarTemplate.get("properties");
                ObjectNode prop = (ObjectNode) properties.get(element.get("schema:name").textValue());
                if (prop.has("items")) {
                    prop.replace("items", element);
                } else {
                    properties.replace(element.get("schema:name").textValue(), element);
                }
            });

            // PUT https://resource.arp3.orgx/templates/https%3A%2F%2Frepo.arp3.orgx%2Ftemplates%2Fe5c9c38c-e436-472b-affa-ea835a92aba8?folder_id=https:%2F%2Frepo.arp3.orgx%2Ffolders%2F422b2a95-3796-42ed-983b-6b5a269814f0
            HttpRequest httpRequest = HttpRequest.newBuilder()
                    .uri(new URI(resUrl))
                    .headers("Authorization", "apiKey " + cedarParams.apiKey, "Content-Type", "application/json", "Accept", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(new ObjectMapper().writeValueAsString(cedarTemplate)))
                    .build();

            HttpResponse<String> updateTemplateResponse = client.send(httpRequest, ofString());
            if (updateTemplateResponse.statusCode() != 200) {
                throw new Exception("An error occurred during uploading the template: " + cedarTemplate.get("schema:name").textValue()+": "+updateTemplateResponse.body());
            }

            // The template update doesn't return the complete template, so we need to get it again
            HttpResponse<String> getTemplateAgainResponse = client.send(getTemplateRequest, ofString());
            if (getTemplateAgainResponse.statusCode() != 200) {
                throw new Exception("An error occurred during uploading the template: " + cedarTemplate.get("schema:name").textValue()+": "+getTemplateAgainResponse.body());
            }

            // Make the artifact open to be viewed in OpenView
            HttpRequest makeArtifactOpen = HttpRequest.newBuilder()
                    .uri(new URI("https://resource." + cedarDomain + "/command/make-artifact-open"))
                    .headers("Authorization", "apiKey " + cedarParams.apiKey, "Content-Type", "application/json", "Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"@id\":\""+cedarId+"\"}"))
                    .build();
            HttpResponse<String> makeArtifactOpenResponse = client.send(makeArtifactOpen, ofString());
            if (makeArtifactOpenResponse.statusCode() != 200) {
                throw new Exception("An error occurred during making template open: " + cedarTemplate.get("schema:name").textValue()+": "+makeArtifactOpenResponse.body());
            }

            // Now return the reloaded template JSON
            return getTemplateAgainResponse.body();
        }
        // If not found, create it now
        else if (templateExistsResponse.statusCode() == 404) {
            // TODO! Need to handle existing element vs newly created
            // Update the template with the uploaded elements, to have their real @id
            List<JsonNode> elements = exportElements(cedarTemplate, cedarParams, templateFolderId, client, false);
            elements.forEach(element -> {
                ObjectNode properties = (ObjectNode) cedarTemplate.get("properties");
                ObjectNode prop = (ObjectNode) properties.get(element.get("schema:name").textValue());
                if (prop.has("items")) {
                    prop.replace("items", element);
                } else {
                    properties.replace(element.get("schema:name").textValue(), element);
                }
            });

            // PUT https://resource.arp3.orgx/templates/https%3A%2F%2Frepo.arp3.orgx%2Ftemplates%2Fe5c9c38c-e436-472b-affa-ea835a92aba8?folder_id=https:%2F%2Frepo.arp3.orgx%2Ffolders%2F422b2a95-3796-42ed-983b-6b5a269814f0
            String urlWithFolder = "https://resource." + cedarDomain + "/templates/"+cedarIdEncoded+"?folder_id=" + encodedFolderId;
            HttpRequest httpRequest = HttpRequest.newBuilder()
                    .uri(new URI(urlWithFolder))
                    .headers("Authorization", "apiKey " + cedarParams.apiKey, "Content-Type", "application/json", "Accept", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(new ObjectMapper().writeValueAsString(cedarTemplate)))
                    .build();

            HttpResponse<String> uploadTemplateResponse = client.send(httpRequest, ofString());
            if (uploadTemplateResponse.statusCode() != 201 && uploadTemplateResponse.statusCode() != 200) {
                throw new Exception("An error occurred during uploading the template: " + cedarTemplate.get("schema:name").textValue()+": "+uploadTemplateResponse.body());
            }
            return uploadTemplateResponse.body();
        }

        // Anything else is an error
        throw new Exception("An error occurred during uploading the template: " + cedarTemplate.get("schema:name").textValue()+": "+templateExistsResponse.body());
    }
    
    public List<JsonNode> extractTemplateElements(JsonNode cedarResource, ExportToCedarParams cedarParams) throws Exception {
        //TODO: uncomment the line below and delete the UnsafeHttpClient, that is for testing purposes only, until we have working CEDAR certs
        // HttpClient client = HttpClient.newHttpClient();
        HttpClient client = getUnsafeHttpClient();
        return exportElements(cedarResource, cedarParams, cedarParams.folderId, client, false);
    }

    public List<JsonNode> extractTemplateFields(JsonNode cedarResource, ExportToCedarParams cedarParams) throws Exception {
        //TODO: uncomment the line below and delete the UnsafeHttpClient, that is for testing purposes only, until we have working CEDAR certs
        // HttpClient client = HttpClient.newHttpClient();
        HttpClient client = getUnsafeHttpClient();
        return exportFields(cedarResource, cedarParams, client);
    }

    // Extracts the resources from the given CEDAR template, TemplateElements and TemplateFields 
    public List<JsonNode> extractResources(JsonNode cedarResource, ExportToCedarParams cedarParams) throws Exception {
        //TODO: uncomment the line below and delete the UnsafeHttpClient, that is for testing purposes only, until we have working CEDAR certs
        // HttpClient client = HttpClient.newHttpClient();
        HttpClient client = getUnsafeHttpClient();
        return exportElements(cedarResource, cedarParams, cedarParams.folderId, client, true);
    }
    
    public ExportToCedarParams getExtractParams(JsonNode extractParams) throws Exception {
        ExportToCedarParams extractToCedarParams = new ExportToCedarParams();
        JsonNode cedarParams = extractParams.get("cedarParams");

        if (cedarParams.has("apiKey") && !cedarParams.get("apiKey").isNull()) {
            extractToCedarParams.apiKey = cedarParams.get("apiKey").textValue();
        }

        if (cedarParams.has("folderId") && !cedarParams.get("folderId").isNull()) {
            extractToCedarParams.folderId = cedarParams.get("folderId").textValue();
        }

        extractToCedarParams.cedarDomain = arpConfig.get("arp.cedar.domain");
        
        return extractToCedarParams;
    }

    private List<JsonNode> exportElements(JsonNode cedarTemplate, ExportToCedarParams cedarParams, String templateFolderId, HttpClient client, boolean extractFields) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        String apiKey = cedarParams.apiKey;
        String cedarDomain = cedarParams.cedarDomain;
        String elementsFolderId = checkOrCreateFolder(templateFolderId, "elements", apiKey, cedarDomain, client);
        String encodedFolderId = URLEncoder.encode(elementsFolderId, StandardCharsets.UTF_8);
        List<Pair<HttpRequest, HttpRequest>> templateElementsRequests = new ArrayList<>();

        cedarTemplate.get("properties").forEach(prop -> {
            if ((prop.has("@type") && prop.get("@type").textValue().equals("https://schema.metadatacenter.org/core/TemplateElement")) ||
                    (prop.has("items") && (prop.get("items").has("@type") && prop.get("items").get("@type").textValue().equals("https://schema.metadatacenter.org/core/TemplateElement")))) {
                try {
                    var cedarUuid = prop.has("@id")
                            ? prop.get("@id").textValue()
                            : null;
                    if (prop.has("items")) {
                        prop = prop.get("items");
                        cedarUuid = prop.get("@id").textValue();
                    }
                    // If cedarUuid is already an URL use it as-is, otherwise generate one based in @id being a uuid
                    String cedarId = cedarUuid.startsWith("http")  ? cedarUuid : "https://repo." + cedarDomain + "/template-elements/" + cedarUuid;
                    String cedarIdEncoded = URLEncoder.encode(cedarId);
                    String resUrl = "https://resource." + cedarDomain + "/template-elements/"+cedarIdEncoded;

                    // Replace the UUID with the actual cedar URL format ID
                    ((ObjectNode)prop).put("@id",cedarId);

                    HttpRequest getElementRequest = HttpRequest.newBuilder()
                            .uri(new URI(resUrl))
                            .headers("Authorization", "apiKey " + cedarParams.apiKey, "Content-Type", "application/json", "Accept", "application/json")
                            .GET()
                            .build();
                    HttpResponse<String> elementExistsResponse = client.send(getElementRequest, ofString());

                    // if element exists, just update
                    if (elementExistsResponse.statusCode() == 200) {
                        String json = new ObjectMapper().writeValueAsString(prop);
                        HttpRequest httpRequest = HttpRequest.newBuilder()
                                .uri(new URI(resUrl))
                                .headers("Authorization", "apiKey " + apiKey, "Content-Type", "application/json", "Accept", "application/json")
                                .PUT(HttpRequest.BodyPublishers.ofString(json))
                                .build();

                        // The right is the GET request to get the Element after update
                        templateElementsRequests.add(new ImmutablePair<>(httpRequest, getElementRequest));

                    }
                    // Create the element
                    else {
                        String urlWithFolder = resUrl+"?folder_id=" + encodedFolderId;
                        String json = new ObjectMapper().writeValueAsString(prop);
                        HttpRequest httpRequest = HttpRequest.newBuilder()
                                .uri(new URI(urlWithFolder))
                                .headers("Authorization", "apiKey " + apiKey, "Content-Type", "application/json", "Accept", "application/json")
                                .PUT(HttpRequest.BodyPublishers.ofString(json))
                                .build();
                        // the right null marks that no need for a GET after this request
                        templateElementsRequests.add(new ImmutablePair<>(httpRequest, null));
                    }
                    
                    if (extractFields) {
                        // Extract the fields from the element
                        exportFields(prop, cedarParams, client);
                    }

                } catch (Exception e) {
                    throw new RuntimeException(e.getMessage());
                }
            }
        });
        
        List<HttpResponse<String>> responses = templateElementsRequests.stream()
                .map(requestAndCrateFlag -> client.sendAsync(requestAndCrateFlag.getLeft(), ofString())
                        .thenApply(response -> {
                            if (response.statusCode() != 201 && response.statusCode() != 200) {
                                throw new RuntimeException("An error occured during uploading the template elements for template '" + cedarTemplate.get("schema:name").textValue()+"': "+response.body());
                            }

                            // If request was for creating the elem, we are done, the response contains the element JSON
                            if (requestAndCrateFlag.getRight() == null) {
                                return response;
                            }
                            // GET the contents again and return that for further processing
                            try {
                                HttpResponse<String> updatedResult = client.send(requestAndCrateFlag.getRight(), ofString());
                                if (response.statusCode() != 200) {
                                    throw new RuntimeException("An error occured during uploading the template elements for template '" + cedarTemplate.get("schema:name").textValue()+"': "+updatedResult.body());
                                }
                                return updatedResult;
                            } catch (Exception ex) {
                                ex.printStackTrace();
                                throw new RuntimeException("An error occured during uploading the template elements for template '" + cedarTemplate.get("schema:name").textValue()+"': "+ex.getMessage());
                            }

                        }))
                .map(CompletableFuture::join)
                .toList();
        
        return responses.stream().map(response -> {
            try {
                return mapper.readTree(response.body());
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        }).collect(Collectors.toList());

    }

    private List<JsonNode> exportFields(JsonNode cedarTemplate, ExportToCedarParams cedarParams, HttpClient client) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        String apiKey = cedarParams.apiKey;
        String cedarDomain = cedarParams.cedarDomain;
        String templateFolderId = cedarParams.folderId;
        String fieldsFolderId = checkOrCreateFolder(templateFolderId, "fields", apiKey, cedarDomain, client);
        String encodedFolderId = URLEncoder.encode(fieldsFolderId, StandardCharsets.UTF_8);
        List<Pair<HttpRequest, HttpRequest>> templateFieldsRequests = new ArrayList<>();

        cedarTemplate.get("properties").forEach(prop -> {
            if ((prop.has("@type") && prop.get("@type").textValue().equals("https://schema.metadatacenter.org/core/TemplateField")) ||
                    (prop.has("items") && (prop.get("items").has("@type") && prop.get("items").get("@type").textValue().equals("https://schema.metadatacenter.org/core/TemplateField")))) {
                try {
                    var cedarUuid = prop.has("@id")
                            ? prop.get("@id").textValue()
                            : null;
                    if (prop.has("items")) {
                        prop = prop.get("items");
                        cedarUuid = prop.get("@id").textValue();
                    }
                    // If cedarUuid is already an URL use it as-is, otherwise generate one based in @id being a uuid
                    String cedarId = cedarUuid.startsWith("http")  ? cedarUuid : "https://repo." + cedarDomain + "/template-fields/" + cedarUuid;
                    String cedarIdEncoded = URLEncoder.encode(cedarId, StandardCharsets.UTF_8);
                    String resUrl = "https://resource." + cedarDomain + "/template-fields/"+cedarIdEncoded;

                    // Replace the UUID with the actual cedar URL format ID
                    ((ObjectNode)prop).put("@id",cedarId);
                    
                    // Add initial pav:version if not present
                    if (!prop.has("pav:version")) {
                        ((ObjectNode)prop).put("pav:version", "0.0.1");
                    }
                    
                    // Add draft status if not present
                    if (!prop.has("bibo:status")) {
                        ((ObjectNode)prop).put("bibo:status", "bibo:draft");
                    }
                    HttpRequest getElementRequest = HttpRequest.newBuilder()
                            .uri(new URI(resUrl))
                            .headers("Authorization", "apiKey " + cedarParams.apiKey, "Content-Type", "application/json", "Accept", "application/json")
                            .GET()
                            .build();
                    HttpResponse<String> elementExistsResponse = client.send(getElementRequest, ofString());

                    // if element exists, just update
                    if (elementExistsResponse.statusCode() == 200) {
                        String json = new ObjectMapper().writeValueAsString(prop);
                        HttpRequest httpRequest = HttpRequest.newBuilder()
                                .uri(new URI(resUrl))
                                .headers("Authorization", "apiKey " + apiKey, "Content-Type", "application/json", "Accept", "application/json")
                                .PUT(HttpRequest.BodyPublishers.ofString(json))
                                .build();

                        // The right is the GET request to get the Element after update
                        templateFieldsRequests.add(new ImmutablePair<>(httpRequest, getElementRequest));

                    } else {
                        String urlWithFolder = resUrl+"?folder_id=" + encodedFolderId;
                        String json = new ObjectMapper().writeValueAsString(prop);
                        HttpRequest httpRequest = HttpRequest.newBuilder()
                                .uri(new URI(urlWithFolder))
                                .headers("Authorization", "apiKey " + apiKey, "Content-Type", "application/json", "Accept", "application/json")
                                .PUT(HttpRequest.BodyPublishers.ofString(json))
                                .build();
                        // the right null marks that no need for a GET after this request
                        templateFieldsRequests.add(new ImmutablePair<>(httpRequest, null));
                    }

                } catch (Exception e) {
                    throw new RuntimeException(e.getMessage());
                }
            }
        });

        List<HttpResponse<String>> responses = templateFieldsRequests.stream()
                .map(requestAndCrateFlag -> client.sendAsync(requestAndCrateFlag.getLeft(), ofString())
                        .thenApply(response -> {
                            if (response.statusCode() != 201 && response.statusCode() != 200) {
                                throw new RuntimeException("An error occured during uploading the template fields for resource '" + cedarTemplate.get("schema:name").textValue()+"': "+response.body());
                            }

                            // If request was for creating the elem, we are done, the response contains the element JSON
                            if (requestAndCrateFlag.getRight() == null) {
                                return response;
                            }
                            // GET the contents again and return that for further processing
                            try {
                                HttpResponse<String> updatedResult = client.send(requestAndCrateFlag.getRight(), ofString());
                                if (response.statusCode() != 200) {
                                    throw new RuntimeException("An error occured during uploading the template fields for resource '" + cedarTemplate.get("schema:name").textValue()+"': "+updatedResult.body());
                                }
                                return updatedResult;
                            } catch (Exception ex) {
                                ex.printStackTrace();
                                throw new RuntimeException("An error occured during uploading the template fields for resource '" + cedarTemplate.get("schema:name").textValue()+"': "+ex.getMessage());
                            }

                        }))
                .map(CompletableFuture::join)
                .toList();

        return responses.stream().map(response -> {
            try {
                return mapper.readTree(response.body());
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }
        }).collect(Collectors.toList());

    }

    public HttpClient getUnsafeHttpClient() throws NoSuchAlgorithmException, KeyManagementException {
        TrustManager[] trustAllCerts = new TrustManager[] { new X509TrustManager() {
            public X509Certificate[] getAcceptedIssuers() {
                return new X509Certificate[0];
            }
            public void checkClientTrusted(X509Certificate[] certs, String authType) {}
            public void checkServerTrusted(X509Certificate[] certs, String authType) {}
        } };
        SSLContext sslContext = SSLContext.getInstance("SSL");
        sslContext.init(null, trustAllCerts, new SecureRandom());
        return HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(30))
                .sslContext(sslContext)
                .build();
    }

    public List<String> getExternalVocabValues(JsonObject cedarFieldTemplate) {
        List<String> externalVocabUrls = getExternalVocabValuesUrls(cedarFieldTemplate);
        List<String> externalVocabStrings = new ArrayList<>();
        
        try {
            externalVocabStrings = collectExternalVocabStrings(externalVocabUrls, cedarFieldTemplate);
        } catch (Exception ex) {
            logger.log(Level.SEVERE, "Failed collecting external vocabulary values for field: " + cedarFieldTemplate.get("schema:name").getAsString() + " with error: " + ex.getMessage(), ex);
        }
        
        return externalVocabStrings;
    }

    public List<String> getPrefLabelsFromClasses(JsonObject cedarTemplateField) {
        List<String> prefLabels = new ArrayList<>();
        JsonObject valueConstraints = cedarTemplateField.has("items") && cedarTemplateField.has("type") ? 
                JsonHelper.getJsonObject(cedarTemplateField, "items._valueConstraints") : 
                JsonHelper.getJsonObject(cedarTemplateField, "_valueConstraints");
        
        if (valueConstraints != null) {
            JsonArray classes = valueConstraints.getAsJsonArray("classes");
            if (classes != null) {
                for (JsonElement classElement : classes) {
                    JsonObject classObject = classElement.getAsJsonObject();
                    if (classObject.has("prefLabel")) {
                        prefLabels.add(classObject.get("prefLabel").getAsString());
                    }
                }
            }
        }
        
        return prefLabels;
    }

    public List<String> getExternalVocabValuesUrls(JsonObject cedarTemplateField) {
        List<String> externalVocabUrls = new ArrayList<>();
        JsonObject valueConstraints = cedarTemplateField.has("items") && cedarTemplateField.has("type") ? 
                JsonHelper.getJsonObject(cedarTemplateField, "items._valueConstraints") : 
                JsonHelper.getJsonObject(cedarTemplateField, "_valueConstraints");
        if (valueConstraints != null) {
            JsonArray branches = valueConstraints.getAsJsonArray("branches");
            if (branches != null) {
                String branchesTemplate = arpConfig.get("terminology.url.branches");
                for (JsonElement branchElement : branches) {
                    JsonObject branch = branchElement.getAsJsonObject();
                    String encodedUri = URLEncoder.encode(branch.get("uri").getAsString(), StandardCharsets.UTF_8);
                    externalVocabUrls.add(String.format(branchesTemplate, branch.get("acronym").getAsString(), encodedUri));
                }
            }
            JsonArray valueSets = valueConstraints.getAsJsonArray("valueSets");
            if (valueSets != null) {
                String valueSetsTemplate = arpConfig.get("terminology.url.valueSets");
                for (JsonElement valueSetElement : valueSets) {
                    JsonObject valueSet = valueSetElement.getAsJsonObject();
                    String encodedUri = URLEncoder.encode(valueSet.get("uri").getAsString(), StandardCharsets.UTF_8);
                    externalVocabUrls.add(String.format(valueSetsTemplate, valueSet.get("vsCollection").getAsString(), encodedUri, valueSet.get("numTerms").getAsString()));
                }
            }
            JsonArray ontologies = valueConstraints.getAsJsonArray("ontologies");
            if (ontologies != null) {
                String ontologiesTemplate = arpConfig.get("terminology.url.ontologies");
                for (JsonElement ontologyElement : ontologies) {
                    JsonObject ontologyObject = ontologyElement.getAsJsonObject();
                    String encodedUri = URLEncoder.encode(ontologyObject.get("uri").getAsString(), StandardCharsets.UTF_8);
                    externalVocabUrls.add(String.format(ontologiesTemplate, ontologyObject.get("acronym").getAsString(), encodedUri));
                }
            }
        }

        return externalVocabUrls;
    }

    /**
     * Fetches external vocabulary values from a single URL with pagination support.
     * Follows the nextPage field in the response to get all vocabulary values.
     * 
     * @param url The URL to fetch vocabulary values from
     * @param client The HTTP client to use
     * @param cedarApiKey The CEDAR API key for authentication
     * @return List of vocabulary labels from all pages
     */
    private List<String> fetchExternalVocabValuesFromUrl(String url, HttpClient client, String cedarApiKey) {
        List<String> allLabels = new ArrayList<>();
        String currentUrl = url;
        
        try {
            while (currentUrl != null && !currentUrl.trim().isEmpty()) {
                HttpRequest.Builder requestBuilder = HttpRequest.newBuilder()
                    .uri(new URI(currentUrl));
        
                // Add authorization header if API key is available
                if (cedarApiKey != null && !cedarApiKey.trim().isEmpty()) {
                    requestBuilder.header("Authorization", "apiKey " + cedarApiKey);
                } else {
                    logger.log(Level.WARNING, "No API key found for CEDAR proxy. Please check the arp.cedar.proxyApiKey configuration.");
                }
        
                HttpRequest getExternalVocabValues = requestBuilder.build();
                String externalVocabValues = client.send(getExternalVocabValues, ofString()).body();
                JsonNode externalVocabValuesJson = new ObjectMapper().readTree(externalVocabValues);
                
                // Extract the collection of vocabulary values
                JsonNode externalVocabValuesCollection = externalVocabValuesJson.has("collection") ? 
                    externalVocabValuesJson.get("collection") : externalVocabValuesJson;
                
                // Extract labels from current page
                externalVocabValuesCollection.forEach(value -> {
                    if (value.has("prefLabel")) {
                        allLabels.add(value.get("prefLabel").textValue());
                    }
                });
                
                // Check for next page and construct the next URL
                currentUrl = null;
                if (externalVocabValuesJson.has("nextPage")) {
                    JsonNode nextPageNode = externalVocabValuesJson.get("nextPage");
                    if (!nextPageNode.isNull() && !nextPageNode.asText().trim().isEmpty()) {
                        // Takes too much time to load more than 2000 values
                        if (nextPageNode.asDouble() > 4) {
                            break;
                        }
                        // Replace the existing page parameter with the next page number
                        String nextPageValue = nextPageNode.asText();
                        if (url.contains("page=")) {
                            // Replace existing page parameter
                            currentUrl = url.replaceAll("page=\\d+", "page=" + nextPageValue);
                        } else {
                            // Add page parameter if it doesn't exist
                            if (url.contains("?")) {
                                currentUrl = url + "&page=" + nextPageValue;
                            } else {
                                currentUrl = url + "?page=" + nextPageValue;
                            }
                        }
                    }
                }
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "Failed to fetch external vocabulary from URL: " + url, e);
        }
        
        return allLabels;
    }

    public List<String> collectExternalVocabStrings(List<String> externalVocabUrls, JsonObject cedarTemplateField) throws URISyntaxException, IOException, InterruptedException, NoSuchAlgorithmException, KeyManagementException {
        List<String> externalVocabStrings = new ArrayList<>();
        //TODO: uncomment the line below and delete the UnsafeHttpClient, that is for testing purposes only, until we have working CEDAR certs
        // HttpClient client = HttpClient.newHttpClient();
        HttpClient client = getUnsafeHttpClient();
        // Get the CEDAR proxy API key from configuration
        String cedarApiKey = arpConfig.get("arp.cedar.proxyApiKey");
        
        // Create a list of CompletableFuture for parallel processing
        List<CompletableFuture<List<String>>> futures = externalVocabUrls.stream()
            .map(url -> CompletableFuture.supplyAsync(() -> {
                return fetchExternalVocabValuesFromUrl(url, client, cedarApiKey);
            }))
            .toList();
        
        // Wait for all futures to complete and combine results
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        futures.forEach(future -> {
            try {
                externalVocabStrings.addAll(future.get());
            } catch (Exception e) {
                logger.log(Level.WARNING, "Failed to process external vocabulary results", e);
            }
        });

        List<String> directVocabValues = getPrefLabelsFromClasses(cedarTemplateField);
        externalVocabStrings.addAll(directVocabValues);

        return externalVocabStrings;
    }

    // If we have performance issues with this method, the "deprecated" property could be added to the 
    // DatasetFieldTypeArp props, and set during the import from CEDAR in createOrUpdateMdbFromCedarTemplate
    // DatasetVersions should be considered in all cases if we want to allow deprecated fields in specific versions
    public boolean isDeprecatedField(DatasetFieldType datasetFieldType) {
        DatasetFieldTypeArp datasetFieldTypeArp = arpMetadataBlockServiceBean.findDatasetFieldTypeArpForFieldType(datasetFieldType);
        JsonObject cedarFieldTemplate = new Gson().fromJson(datasetFieldTypeArp.getCedarDefinition(), JsonObject.class);
        return isDeprecatedField(cedarFieldTemplate);
    }
    
    public boolean isDeprecatedField(JsonObject cedarFieldTemplate) {
        var deprecatedField = getJsonElement(cedarFieldTemplate, "_arp.dataverse.deprecated");
        return deprecatedField != null && !deprecatedField.isJsonNull() && deprecatedField.getAsBoolean();
    }

    // Removes deprecated children from the datasetField and returns true if all children are deprecated
    public boolean areAllChildrenDeprecated(DatasetField datasetField) {
        AtomicBoolean deprecatedChildrenWasRemoved = new AtomicBoolean(false);
        AtomicBoolean allChildrenAreDeprecated = new AtomicBoolean(false);
        datasetField.getDatasetFieldCompoundValues().forEach(cv -> {
            if (cv.getChildDatasetFields().removeIf(childField -> isDeprecatedField(childField.getDatasetFieldType()))) {
                deprecatedChildrenWasRemoved.set(true);
            }
            if (deprecatedChildrenWasRemoved.get()) {
                allChildrenAreDeprecated.set(allChildrenAreDeprecated.get() || cv.getChildDatasetFields().isEmpty());
            }
        });
        return allChildrenAreDeprecated.get();
    }
    
    public List<ControlledVocabularyValue> collectExternalVocabValues(DatasetFieldType datasetFieldType) throws ArpException {
        DatasetFieldTypeArp datasetFieldTypeArp = arpMetadataBlockServiceBean.findDatasetFieldTypeArpForFieldType(datasetFieldType);
        List<ControlledVocabularyValue> externalVocabValues = new ArrayList<>();
        try {
            JsonObject cedarFieldTemplate = new Gson().fromJson(datasetFieldTypeArp.getCedarDefinition(), JsonObject.class);
            List<String> externalVocabUrls = getExternalVocabValuesUrls(cedarFieldTemplate);
            int i = 0;
            var controlledVocabValues = controlledVocabularyValueService.findByDatasetFieldTypeId(datasetFieldType.getId());
            if (externalVocabUrls != null) {
                for (var externalString : collectExternalVocabStrings(externalVocabUrls, cedarFieldTemplate)) {
                    //At this point we presume there are no duplicated values in the lists, even if there are duplicated values
                    //only their index will be the same, but DV can handle this
                    var controlledVocabValue = controlledVocabValues.stream().filter(cvv -> cvv.getStrValue().equals(externalString)).findFirst();
                    ControlledVocabularyValue cvv;
                    if (controlledVocabValue.isPresent()) {
                        cvv = controlledVocabValue.get();
                        cvv.setDisplayOrder(i);
                    } else {
                        cvv = new ControlledVocabularyValue();
                        cvv.setStrValue(externalString);
                        cvv.setDatasetFieldType(datasetFieldType);
                        cvv.setDisplayOrder(i);
                        cvv.setIdentifier("");
                    }
                    externalVocabValues.add(cvv);
                    i++;
                }
            }
        } catch (Exception e) {
            String errorMessage;
            if (datasetFieldTypeArp != null && datasetFieldTypeArp.getFieldType() != null && datasetFieldTypeArp.getFieldType().getName() != null) {
                errorMessage = "Failed to collect external vocabulary values for " + datasetFieldTypeArp.getFieldType().getName()  + ". Details: " + e.getMessage();
            } else {
                errorMessage = "Failed to collect external vocabulary values. Details: " + e.getMessage();
            }
            logger.severe(errorMessage);
            throw new ArpException(errorMessage);
        }
        
        return externalVocabValues;
    }


    public void updateMetadatablockNamesaceUris(Map<String, String> mdbToNamespaceUri) {
        mdbToNamespaceUri.keySet().forEach(name -> {
            var mdb = metadataBlockService.findByName(name);
            if (mdb == null) {
                throw new Error("Invalid metadatablock name '"+name+"'");
            }
            var uri = mdbToNamespaceUri.get(name);
            if (uri.equals("null")) {
                mdb.setNamespaceUri(null);
            }
            else {
                mdb.setNamespaceUri(uri);
            }
        });
    }
    
    public String convertTemplateToDvMdb(String cedarTemplate, Set<String> overridePropNames) throws Exception {
        String conversionResult;
        
        try {
            CedarTemplateToDvMdbConverter cedarTemplateToDvMdbConverter = new CedarTemplateToDvMdbConverter(this);
            conversionResult = cedarTemplateToDvMdbConverter.processCedarTemplate(cedarTemplate, overridePropNames);
        } catch (Exception exception) {
            throw new Exception("An error occurred during converting the template", exception);
        }
        
        return conversionResult;
    }

    public String convertTemplateToDescriboProfile(String cedarTemplate, String language) throws Exception {
        String conversionResult;

        try {
            CedarTemplateToDescriboProfileConverter cedarTemplateToDescriboProfileConverter = new CedarTemplateToDescriboProfileConverter(language, this);
            conversionResult = cedarTemplateToDescriboProfileConverter.processCedarTemplate(cedarTemplate);
        } catch (Exception exception) {
            throw new Exception("An error occurred during converting the template", exception);
        }

        return conversionResult;
    }

    public MetadataBlock loadDatasetFields(List<String> lines, String templateName, String templateJson) throws Exception {
        return loadDatasetFields(lines, templateName, templateJson, new ArrayList<>());
    }

    // This function is copied from edu.harvard.iq.dataverse.api.DatasetFieldServiceApi but modified to process String lists.
    // Unlike the original, it also removes the controlled vocabulary values that are not in the template (see
    // ControlledVocabularyPruner) and adds what it did to prunedVocabularies.
    public MetadataBlock loadDatasetFields(List<String> lines, String templateName, String templateJson,
                                           List<ControlledVocabularyPruner.Result> prunedVocabularies) throws Exception {
        ActionLogRecord alr = new ActionLogRecord(ActionLogRecord.ActionType.Admin, "loadDatasetFields");
        Map<String, Set<String>> vocabularyLabels = new LinkedHashMap<>();
        Set<String> externalValueFields = new HashSet<>();
        alr.setInfo( templateName );
        String splitBy = "\t";
        int lineNumber = 0;
        DatasetFieldServiceApi.HeaderType header = null;
        JsonArrayBuilder responseArr = JsonUtil.createArrayBuilder();
        String[] values;
        Gson gson = new Gson();
        JsonObject cedarTemplate = gson.fromJson(templateJson, JsonObject.class);
        var cedarFieldJsonDefs = JsonHelper.collectTemplateFields(cedarTemplate);
        var conformsToId = cedarTemplate.get("@id").getAsString();
        try {
            for (String line : lines) {
                if (line.equals("")) {
                    continue;
                }
                lineNumber++;
                values = line.split(splitBy);
                if (values[0].startsWith("#")) { // Header row
                    switch (values[0]) {
                        case "#metadataBlock":
                            header = DatasetFieldServiceApi.HeaderType.METADATABLOCK;
                            break;
                        case "#datasetField":
                            header = DatasetFieldServiceApi.HeaderType.DATASETFIELD;
                            break;
                        case "#controlledVocabulary":
                            header = DatasetFieldServiceApi.HeaderType.CONTROLLEDVOCABULARY;
                            break;
                        default:
                            throw new IOException("Encountered unknown #header type at line lineNumber " + lineNumber);
                    }
                } else {
                    switch (header) {
                        case METADATABLOCK:
                            var mdb = parseMetadataBlock(values);
                            responseArr.add( JsonUtil.createObjectBuilder()
                                    .add("name", mdb.getName())
                                    .add("type", "MetadataBlock"));
                            // Add/update MetadataBlockArp values
                            var mdbArp = arpMetadataBlockServiceBean.findMetadataBlockArpForMetadataBlock(mdb);
                            if (mdbArp == null) {
                                mdbArp = new MetadataBlockArp();
                            }
                            mdbArp.setMetadataBlock(mdb);
                            mdbArp.setCedarDefinition(templateJson);
                            mdbArp.setRoCrateConformsToId(convertCedarTemplateIdToW3id(conformsToId));
                            arpMetadataBlockServiceBean.save(mdbArp);
                            break;

                        case DATASETFIELD:
                            var dsf = parseDatasetField(values);
                            var fieldName = dsf.getName();
                            responseArr.add( JsonUtil.createObjectBuilder()
                                    .add("name", fieldName)
                                    .add("type", "DatasetField") );
                            // Add/update DatasetFieldTypeArp value
                            var dsfArp = arpMetadataBlockServiceBean.findDatasetFieldTypeArpForFieldType(dsf);
                            if (dsfArp == null) {
                                dsfArp = new DatasetFieldTypeArp();
                            }
                            // Make sure we convert ':' to '.' (CEDAR doesn't support field names with dots)
                            var cedarFieldDef = cedarFieldJsonDefs.get(fieldName.replace(":", ".")).getAsJsonObject();
                            dsfArp.setCedarDefinition(cedarFieldDef.toString());
                            // if it is an array, get the actual field def where we store the _arp values
                            if (cedarFieldDef.has("items")) {
                                cedarFieldDef = cedarFieldDef.getAsJsonObject("items");
                            }
                            // Set values form _arp.dataverse
                            var _arpData = cedarFieldDef.has("_arp")
                                    ? cedarFieldDef.get("_arp").getAsJsonObject() : null;
                            if (_arpData != null) {
                                var dataverseData = _arpData.getAsJsonObject("dataverse");
                                if (dataverseData.has("displayNameField")) {
                                    var displayNameField = dataverseData.get("displayNameField").getAsString().strip();
                                    if (displayNameField.length() != 0) {
                                        dsfArp.setDisplayNameField(displayNameField);
                                    }
                                }
                            }

                            // Connect dsfArp with the original dsf
                            dsfArp.setFieldType(dsf);
                            var override = arpMetadataBlockServiceBean.findOverrideByOriginal(dsf);
                            dsfArp.setOverride(override);
                            JsonElement cedarDef = cedarFieldJsonDefs.get(fieldName).getAsJsonObject().has("items") ? cedarFieldJsonDefs.get(fieldName).getAsJsonObject().get("items") : cedarFieldJsonDefs.get(fieldName);
                            dsfArp.setHasExternalValues(hasExternalValues(cedarDef.getAsJsonObject()));
                            dsfArp = arpMetadataBlockServiceBean.save(dsfArp);
                            if (dsfArp.isHasExternalValues()) {
                                externalValueFields.add(fieldName);
                            }
                            break;

                        case CONTROLLEDVOCABULARY:
                            vocabularyLabels.computeIfAbsent(values[1], name -> new HashSet<>()).add(values[2]);
                            responseArr.add( JsonUtil.createObjectBuilder()
                                    .add("name", parseControlledVocabulary(values))
                                    .add("type", "Controlled Vocabulary") );
                            break;

                        default:
                            throw new IOException("No #header defined in file.");
                    }
                }
            }
            
            MetadataBlock metadataBlock = metadataBlockService.findByName(templateName);
            if (metadataBlock == null) {
                throw new Exception("Failed to create or retrieve metadata block: " + templateName);
            }

            vocabularyLabels.forEach((fieldName, labels) -> {
                DatasetFieldType fieldType = datasetFieldService.findByName(fieldName);
                // Values of fields with external vocabularies come from the terminology server, not from the template
                if (fieldType == null || externalValueFields.contains(fieldName) || fieldType.getMetadataBlock() == null
                        || !templateName.equals(fieldType.getMetadataBlock().getName())) {
                    return;
                }
                prunedVocabularies.add(pruneControlledVocabulary(fieldType, labels));
            });

            return metadataBlock;
            
        } finally {
            actionLogSvc.log(alr);
        }
    }

    /**
     * Removes the controlled vocabulary values of the field whose label is not in keptLabels, unless a dataset, a
     * dataset template or a collection uses them. Those are kept and logged.
     */
    ControlledVocabularyPruner.Result pruneControlledVocabulary(DatasetFieldType fieldType, Set<String> keptLabels) {
        String field = fieldType.getMetadataBlock().getName() + "/" + fieldType.getName();
        // The values parseControlledVocabulary has just saved must be visible to the queries below
        em.flush();
        List<ControlledVocabularyPruner.Value> existing = em.createQuery(
                        "SELECT o.id, o.strValue FROM ControlledVocabularyValue o WHERE o.datasetFieldType = :fieldType",
                        Object[].class)
                .setParameter("fieldType", fieldType)
                .getResultList().stream()
                .map(row -> new ControlledVocabularyPruner.Value((Long) row[0], (String) row[1]))
                .collect(Collectors.toList());
        Set<Long> usedIds = new HashSet<>();
        List<?> usedRows = em.createNativeQuery(
                        "SELECT j.controlledvocabularyvalues_id FROM datasetfield_controlledvocabularyvalue j"
                                + " JOIN controlledvocabularyvalue v ON v.id = j.controlledvocabularyvalues_id WHERE v.datasetfieldtype_id = ?1"
                                + " UNION SELECT s.controlledvocabularyvalue_id FROM dataversesubjects s"
                                + " JOIN controlledvocabularyvalue v ON v.id = s.controlledvocabularyvalue_id WHERE v.datasetfieldtype_id = ?1")
                .setParameter(1, fieldType.getId())
                .getResultList();
        usedRows.forEach(id -> usedIds.add(((Number) id).longValue()));

        ControlledVocabularyPruner.Plan plan = ControlledVocabularyPruner.plan(existing, keptLabels, usedIds);
        List<Long> remove = plan.remove();
        for (int start = 0; start < remove.size(); start += 1000) {
            List<Long> chunk = remove.subList(start, Math.min(start + 1000, remove.size()));
            em.createQuery("DELETE FROM ControlledVocabAlternate a WHERE a.controlledVocabularyValue.id IN :ids")
                    .setParameter("ids", chunk)
                    .executeUpdate();
            em.createQuery("DELETE FROM ControlledVocabularyValue o WHERE o.id IN :ids")
                    .setParameter("ids", chunk)
                    .executeUpdate();
        }
        if (!remove.isEmpty()) {
            // Bulk deletes bypass the persistence context and the shared cache
            Set<Long> removed = new HashSet<>(remove);
            if (fieldType.getControlledVocabularyValues() != null) {
                fieldType.getControlledVocabularyValues().removeIf(cvv -> removed.contains(cvv.getId()));
            }
            Cache cache = em.getEntityManagerFactory().getCache();
            cache.evict(ControlledVocabularyValue.class);
            cache.evict(ControlledVocabAlternate.class);
            cache.evict(DatasetFieldType.class);
            logger.info(field + ": removed " + remove.size() + " controlled vocabulary values that are not in the CEDAR template");
        }
        if (!plan.keptInUse().isEmpty()) {
            logger.warning(field + ": kept " + plan.keptInUse().size()
                    + " controlled vocabulary values that are not in the CEDAR template because they are in use: "
                    + String.join("; ", plan.keptInUse()));
        }
        return new ControlledVocabularyPruner.Result(field, remove.size(), plan.keptInUse());
    }

    //region Copied functions from edu.harvard.iq.dataverse.api.DatasetFieldServiceApi to avoid modifying the base code
    private MetadataBlock parseMetadataBlock(String[] values) {
        //Test to see if it exists by name
        MetadataBlock mdb = metadataBlockService.findByName(values[1]);
        if (mdb == null){
            mdb = new MetadataBlock();
        }
        mdb.setName(values[1]);
        if (!values[2].isEmpty()){
            mdb.setOwner(dataverseService.findByAlias(values[2]));
        }
        mdb.setDisplayName(values[3]);
        if (values.length>4 && !StringUtils.isEmpty(values[4])) {
            mdb.setNamespaceUri(values[4]);
        }

        return metadataBlockService.save(mdb);
    }

    private DatasetFieldType parseDatasetField(String[] values) {

        //First see if it exists
        DatasetFieldType dsf = datasetFieldService.findByName(values[1]);
        if (dsf == null) {
            //if not create new
            dsf = new DatasetFieldType();
        }
        //add(update) values
        dsf.setName(values[1]);
        dsf.setTitle(values[2]);
        dsf.setDescription(values[3]);
        dsf.setWatermark(values[4]);
        dsf.setFieldType(DatasetFieldType.FieldType.valueOf(values[5].toUpperCase()));
        dsf.setDisplayOrder(Integer.parseInt(values[6]));
        dsf.setDisplayFormat(values[7]);
        dsf.setAdvancedSearchFieldType(Boolean.parseBoolean(values[8]));
        dsf.setAllowControlledVocabulary(Boolean.parseBoolean(values[9]));
        dsf.setAllowMultiples(Boolean.parseBoolean(values[10]));
        dsf.setFacetable(Boolean.parseBoolean(values[11]));
        dsf.setDisplayOnCreate(Boolean.parseBoolean(values[12]));
        dsf.setRequired(Boolean.parseBoolean(values[13]));
        if (!StringUtils.isEmpty(values[14])) {
            dsf.setParentDatasetFieldType(datasetFieldService.findByName(values[14]));
        } else {
            dsf.setParentDatasetFieldType(null);
        }
        dsf.setMetadataBlock(dataverseService.findMDBByName(values[15]));
        if(values.length>16 && !StringUtils.isEmpty(values[16])) {
            dsf.setUri(values[16]);
        }
        return datasetFieldService.save(dsf);
    }

    private String parseControlledVocabulary(String[] values) {

        DatasetFieldType dsv = datasetFieldService.findByName(values[1]);
        //See if it already exists
        /*
         Matching relies on assumption that only one cv value will exist for a given identifier or display value
        If the lookup queries return multiple matches then retval is null
        */
        //First see if cvv exists based on display name
        ControlledVocabularyValue cvv = datasetFieldService.findControlledVocabularyValueByDatasetFieldTypeAndStrValue(dsv, values[2], true);

        //then see if there's a match on identifier
        ControlledVocabularyValue cvvi = null;
        if (values[3] != null && !values[3].trim().isEmpty()){
            cvvi = datasetFieldService.findControlledVocabularyValueByDatasetFieldTypeAndIdentifier(dsv, values[3]);
        }

        //if there's a match on identifier use it
        if (cvvi != null){
            cvv = cvvi;
        }

        //if there's no match create a new one
        if (cvv == null) {
            cvv = new ControlledVocabularyValue();
            cvv.setDatasetFieldType(dsv);
        }

        // Alternate variants for this controlled vocab. value:

        // Note that these are overwritten every time:
        cvv.getControlledVocabAlternates().clear();
        // - meaning, if an alternate has been removed from the tsv file,
        // it will be removed from the database! -- L.A. 5.4

        for (int i = 5; i < values.length; i++) {
            ControlledVocabAlternate alt = new ControlledVocabAlternate();
            alt.setDatasetFieldType(dsv);
            alt.setControlledVocabularyValue(cvv);
            alt.setStrValue(values[i]);
            cvv.getControlledVocabAlternates().add(alt);
        }

        cvv.setStrValue(values[2]);
        cvv.setIdentifier(values[3]);
        cvv.setDisplayOrder(Integer.parseInt(values[4]));
        datasetFieldService.save(cvv);
        return cvv.getStrValue();
    }
    //endregion

    // At this point it is enough to check whether the field follows the DV naming conventions,
    // everything else is checked in checkCedarTemplate when the field is used in an element or a template
    // and the identifier is already checked
    public CedarTemplateErrors checkCedarField(JsonObject fieldObj, List<String> listOfStaticFields, String mdbName) throws Exception {
        var errors = new CedarTemplateErrors();
        var fieldName = fieldObj.get("schema:name").getAsString();
        String aromaType = fieldObj.has("schema:identifier") ? fieldObj.get("schema:identifier").getAsString() : fieldObj.get("schema:name").getAsString();
        if (notFollowsDvNamingConvention(fieldName, listOfStaticFields, aromaType, mdbName)) {
            errors.invalidNames.add(fieldName);
        }
        return errors;
    }

    // "dataverseFile" and "dataverseDataset" are special Template Elements in CEDAR that are used to represent file relations
    // these properties need to be handled differently
    boolean notFollowsDvNamingConvention(String fieldName, List<String> listOfStaticFields, String aromaType, String mdbName) {
        return !fieldName.matches("^(?![_\\W].*_$)[^\\W:]\\w*(:?\\w*)*") ||
                listOfStaticFields.contains(fieldName) && metadataBlockService.findByName(mdbName) == null
                        && !aromaType.equals("dataverseFile") && !aromaType.equals("dataverseDataset");
    }

    public CedarTemplateErrors validateCedarResource(String cedarTemplate, boolean checkOnly, boolean isExport) throws Exception {
        Map<String, String> propAndTermUriMap = listBlocksWithUri();

        // region Static fields from src/main/java/edu/harvard/iq/dataverse/api/Index.java: listOfStaticFields
        List<String> listOfStaticFields = new ArrayList<>();
        Object searchFieldsObject = new SearchFields();
        Field[] staticSearchFields = searchFieldsObject.getClass().getDeclaredFields();
        for (Field fieldObject : staticSearchFields) {
            String staticSearchField;
            try {
                staticSearchField = (String) fieldObject.get(searchFieldsObject);
                listOfStaticFields.add(staticSearchField);
            } catch (IllegalAccessException e) {
            }
        }
        //endregion

        // Check whether resource has an identifier.
        var errors = new CedarTemplateErrors();
        var cedarResource = new GsonBuilder().setPrettyPrinting().create().fromJson(cedarTemplate, JsonObject.class);
        var idNode = cedarResource.get("schema:identifier");
        if (idNode == null) {
            errors.errors.add("Identifier missing");
            return errors;
        }
        
        // Check if the schema:identifier is already in use before importing the template into Dataverse
        if (isExport) {
            var id = cedarResource.get("@id").getAsString();
            var providedVersion = cedarResource.has("pav:version") ? cedarResource.get("pav:version").getAsString() : null;
            if (arpMetadataBlockServiceBean.isDuplicateSchemaIdentifier(idNode.getAsString(), id, providedVersion)) {
                errors.errors.add("Resources with the same schema:identifier must have a version greater than or equal to the existing version. Please update the version of the resource to be imported.");
                return errors;
            }
        }
        
        String mdbId = idNode.getAsString();
        var resourceType = cedarResource.get("@type").getAsString();
        resourceType = resourceType.substring(resourceType.lastIndexOf("/") + 1);
        
        if (resourceType.equals("TemplateField")) {
            return checkCedarField(cedarResource, listOfStaticFields, mdbId);
        } else if (resourceType.equals("TemplateElement") || resourceType.equals("Template")) {
            return checkCedarTemplate(cedarResource, errors, propAndTermUriMap, "/properties",false, listOfStaticFields, mdbId, checkOnly, isExport);
        } else {
            throw new Exception("Unsupported resource type: " + resourceType);
        }
    }

    public CedarTemplateErrors checkCedarTemplate(JsonObject cedarTemplateJson, CedarTemplateErrors cedarTemplateErrors, Map<String, String> dvPropTermUriPairs, String parentPath, Boolean lvl2, List<String> listOfStaticFields, String mdbName, boolean checkOnly, boolean isExport) throws Exception {
       List<String> propNames = getStringList(cedarTemplateJson, "_ui.order");
        JsonElement propsAndLabels = getJsonElement(cedarTemplateJson, "_ui.propertyLabels");
        List<String> propLabels = propsAndLabels.getAsJsonObject().entrySet().stream()
                .map(e -> e.getValue().getAsString()).toList();

        // The "schema:identifier" property is used as the type of the property in AROMA
        String aromaType = cedarTemplateJson.has("schema:identifier") ? cedarTemplateJson.get("schema:identifier").getAsString() : cedarTemplateJson.get("schema:name").getAsString();
        
        List<String> invalidNames = propLabels.stream().collect(
                        Collectors.groupingBy(Function.identity(), Collectors.counting()))
                .entrySet()
                .stream()
                .filter(s -> s.getValue() > 1 ||
                        notFollowsDvNamingConvention(s.getKey(), listOfStaticFields, aromaType, mdbName)
                )
                .map(Map.Entry::getKey)
                .toList();

        if (!invalidNames.isEmpty()) {
            cedarTemplateErrors.invalidNames.addAll(invalidNames);
        }
        
        for (String prop : propNames) {
            JsonObject actProp = getJsonObject(cedarTemplateJson, "properties." + prop);
            var termUri = getStringList(cedarTemplateJson, "properties.@context.properties." + prop + ".enum");
            if (termUri == null || termUri.isEmpty() || termUri.get(0).isBlank()) {
                // richtext fields are not required to have a term URI, they are just for displaying help text
                if (!Optional.ofNullable(getJsonElement(actProp, "_ui.inputType")).map(JsonElement::getAsString).orElse("").equals("richtext")) {
                    cedarTemplateErrors.errors.add(String.format("Term URI for property '%s' is missing", getPropertyLabel(propsAndLabels, prop)));
                }
            }
            // It turns out that collision of prop names with MDB names doesn't cause a problem so no need to check.
            // ie. we can have an MDB named "journal" and a prop name "journal" as well.
            // if (mdbNames.contains(prop)) {
            //    throw new Exception(String.format("Property: '%s' can not be added, because a MetadataBlock already exists with it's name.", prop));
            // }
            String newPath = parentPath + "/" + prop;
            String propType;
            if (actProp.has("@type")) {
                propType = actProp.get("@type").getAsString();
                propType = propType.substring(propType.lastIndexOf("/") + 1);
                if (!checkOnly) {
                    createOverrideIfRequired(actProp, prop, cedarTemplateJson, cedarTemplateErrors, dvPropTermUriPairs, mdbName);
                }

            } else {
                propType = actProp.get("type").getAsString();
                actProp = getJsonObject(actProp, "items");
                String itemsType = actProp.get("@type").getAsString();
                if (itemsType.substring(itemsType.lastIndexOf("/") + 1).equals("TemplateField")) {
                    //checkCedarField(actProp, listOfStaticFields, mdbName);
                    if (!checkOnly) {
                        createOverrideIfRequired(actProp, prop, cedarTemplateJson, cedarTemplateErrors, dvPropTermUriPairs, mdbName);
                    }
                    continue;
                }
            }
            if (propType.equals("TemplateElement") || propType.equals("array")) {
                if (lvl2) {
                    if (isExport) {
                        cedarTemplateErrors.unprocessableElements.add(newPath);
                    } else {
                        cedarTemplateErrors.warnings.add(newPath);
                    }
                    checkCedarTemplate(actProp, cedarTemplateErrors, dvPropTermUriPairs, newPath, false, listOfStaticFields, mdbName, checkOnly, isExport);
                } else {
                    checkCedarTemplate(actProp, cedarTemplateErrors, dvPropTermUriPairs, newPath, true, listOfStaticFields, mdbName, checkOnly, isExport);
                }
            } else {
                if (!propType.equals("TemplateField") && !propType.equals("StaticTemplateField")) {
                    cedarTemplateErrors.unprocessableElements.add(newPath);
                }
            }
        }

        return cedarTemplateErrors;
    }
    
    private String getPropertyLabel(JsonElement propertyLabels, String propName) {
        String propLabel = propName;
        if (propertyLabels.isJsonArray()) {
            for (JsonElement prop : propertyLabels.getAsJsonArray()) {
                JsonObject propObj = prop.getAsJsonObject();
                if (propObj.keySet().contains(propName)) {
                    propLabel = propObj.get(propName).getAsString();
                }
            }
        } else if (propertyLabels.isJsonObject()) {
            JsonObject propObj = propertyLabels.getAsJsonObject();
            if (propObj.keySet().contains(propName)) {
                propLabel = propObj.get(propName).getAsString();
            }
        }
        
        return propLabel;
    }
    
    // props that require DatasetFieldTypeOverride creation are stored in the cedarTemplateErrors.incompatiblePairs
    // these values are processed later when the override(s) are actually saved in: edu.harvard.iq.dataverse.arp.ArpServiceBean.createOrUpdateMdbFromCedarTemplate
    private void createOverrideIfRequired(JsonObject actProp, String propName, JsonObject cedarTemplateJson, CedarTemplateErrors cedarTemplateErrors, Map<String, String> dvPropTermUriPairs, String mdbName) {
        String termUri = Optional.ofNullable(getJsonElement(cedarTemplateJson, "properties.@context.properties." + propName + ".enum[0]")).map(String::valueOf).orElse("").replaceAll("\"", "");
        termUri = termUri.equals("null") ? "" : termUri;
        boolean isNew = true;
        for (var entry: dvPropTermUriPairs.entrySet()) {
            var k = entry.getKey();
            var v = entry.getValue();
            if (v.equals(termUri)) {
                DatasetFieldType original = datasetFieldService.findByName(k);
                // There's no need to create overrides if the original metadata block is updated
                if (original != null && !mdbName.equals(original.getMetadataBlock().getName())) {
                    DatasetFieldTypeOverride override = new DatasetFieldTypeOverride();
                    override.setOriginal(original);
                    override.setTitle(actProp.has("skos:prefLabel") ? actProp.get("skos:prefLabel").getAsString() : "");
                    override.setLocalName(actProp.has("schema:name") ? actProp.get("schema:name").getAsString() : "");
                    cedarTemplateErrors.incompatiblePairs.put(propName, override);
                    isNew = false;
                }
            }
        }

        if (isNew && !dvPropTermUriPairs.containsKey(propName)) {
            dvPropTermUriPairs.put(propName, termUri);
        }
    }

    /**
     * Get all metadata blocks with URI-s
     */
    public Map<String, String> listBlocksWithUri() {
        Map<String, String> propAndTermUriMap = new HashMap<>();
        for (MetadataBlock blk : metadataBlockSvc.listMetadataBlocks()) {
            jsonWithUri(blk).forEach((k, v) -> propAndTermUriMap.merge(k, v, (v1, v2) -> {
                if(!v1.equals(v2)) {
                    throw new AssertionError("duplicate values for key: " + k + " " + v);
                }
                return v1;
            }));
        }

        return propAndTermUriMap;
    }

    /**
     * Collects propertyName-termUri pairs for Dataset fields
     */
    public Map<String, String> jsonWithUri(DatasetFieldType fld) {
        Map<String, String> propAndTermUriMap = new HashMap<>();
        propAndTermUriMap.put(fld.getName(), Optional.ofNullable(fld.getUri()).map(Objects::toString).orElse(""));
        if (!fld.getChildDatasetFieldTypes().isEmpty()) {
            for (DatasetFieldType subFld : fld.getChildDatasetFieldTypes()) {
                jsonWithUri(subFld).forEach((k, v) -> propAndTermUriMap.merge(k, v, (v1, v2) -> {
                    if(!v1.equals(v2))
                        throw new AssertionError("duplicate values for key: " + k + " " + v);
                    return v1;
                }));
            }
        }

        return propAndTermUriMap;
    }

    /**
     * Collects propertyName-termUri pairs for Metadata blocks
     */
    public Map<String, String> jsonWithUri(MetadataBlock blk) {
        Map<String, String> propUriMap = new HashMap<>();
        // It turns out that collision of prop names with MDB names doesn't cause a problem so no need to add to
        // propUriMap. ie. we can have an MDB named "journal" and a prop name "journal" as well.
        //
        // if (mdbNames.contains(prop)) {
        //    throw new Exception(String.format("Property: '%s' can not be added, because a MetadataBlock already exists with it's name.", prop));
        // }
        //propUriMap.put(blk.getName(), Optional.ofNullable(blk.getNamespaceUri()).map(Objects::toString).orElse(""));

        for (DatasetFieldType df : new TreeSet<>(blk.getDatasetFieldTypes())) {
            jsonWithUri(df).forEach((k, v) -> propUriMap.merge(k, v, (v1, v2) -> {
                if(!v1.equals(v2))
                    throw new AssertionError("duplicate values for key: " + k + " " + v);
                return v1;
            }));
        }
        return propUriMap;
    }

    public void updateEnabledMetadataBlocks(String dvIdtf, String metadataBlockName) throws Exception {
        Dataverse dataverse = dataverseService.findByAlias(dvIdtf);
        if (dataverse == null) {
            throw new IllegalArgumentException("Dataverse not found: " + dvIdtf);
        }
        List<MetadataBlock> metadataBlocks = dataverse.getMetadataBlocks();
        MetadataBlock enabledMdb = findMetadataBlock(metadataBlockName);
        if (enabledMdb == null) {
            throw new IllegalArgumentException("Metadata block not found: " + metadataBlockName);
        }
        if (!metadataBlocks.contains(enabledMdb)) {
            metadataBlocks.add(enabledMdb);
        }
        dataverse.setMetadataBlocks(metadataBlocks);
        dataverseService.save(dataverse);
    }

    public void updateMetadataBlock(String dvIdtf, String metadataBlockName) throws Exception {
        HttpClient client = HttpClient.newHttpClient();
        String solrUpdaterAddress = arpConfig.get("arp.solr.updater.address");
        logger.fine("Updating solr, calling "+solrUpdaterAddress);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(solrUpdaterAddress))
                .GET()
                .build();
        HttpResponse<String> solrResponse = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (solrResponse.statusCode() != 200) {
            throw new Exception("Failed to update solr schema");
        }
        updateEnabledMetadataBlocks(dvIdtf, metadataBlockName);
    }


    public static void collectTranslations(String cedarTemplate, String parentPath, Map<String, String> hunTranslations, Map<String, String> enTranslations) {
        Gson gson = new GsonBuilder().setPrettyPrinting().create();
        JsonObject cedarTemplateJson = gson.fromJson(cedarTemplate, JsonObject.class);

        if (parentPath.equals("/properties")) {
            if (cedarTemplateJson.has("hunName")) {
                hunTranslations.put("metadatablock.name", getJsonElement(cedarTemplateJson, "hunName").getAsString());
                hunTranslations.put("metadatablock.displayName", getJsonElement(cedarTemplateJson, "hunName").getAsString());
            }
            if (cedarTemplateJson.has("hunDescription")) {
                hunTranslations.put("metadatablock.description", getJsonElement(cedarTemplateJson, "hunDescription").getAsString());
            }
            enTranslations.put("metadatablock.name", getJsonElement(cedarTemplateJson, "schema:identifier").getAsString());
            enTranslations.put("metadatablock.displayName", getJsonElement(cedarTemplateJson, "schema:name").getAsString());
            enTranslations.put("metadatablock.description", getJsonElement(cedarTemplateJson, "schema:description").getAsString());
        }

        List<String> propNames = getStringList(cedarTemplateJson, "_ui.order");

        for (String prop : propNames) {
            JsonObject actProp = getJsonObject(cedarTemplateJson, "properties." + prop);
            String newPath = parentPath + "/" + prop;
            String propType;

            if (actProp.has("items")) {
                actProp = actProp.getAsJsonObject("items");
            }
            
            setTranslations(actProp, hunTranslations, enTranslations);

            if (actProp.has("@type")) {
                propType = actProp.get("@type").getAsString();
                propType = propType.substring(propType.lastIndexOf("/") + 1);

            } else {
                propType = actProp.get("type").getAsString();
                actProp = getJsonObject(actProp, "items");
                String itemsType = actProp.get("@type").getAsString();
                if (itemsType.substring(itemsType.lastIndexOf("/") + 1).equals("TemplateField")) {
                    continue;
                }
            }
            if (propType.equals("TemplateElement") || propType.equals("array")) {
                setTranslations(actProp, hunTranslations, enTranslations);
                collectTranslations(actProp.toString(), newPath, hunTranslations, enTranslations);
            }
        }
    }
    
    /**
     * Sets the translations of one field. A Hungarian text in the template ({@code hunLabel}/{@code hunDescription})
     * wins. Without one, the value already in hunTranslations (loaded from the language pack) is kept, and the
     * "(magyarul)" placeholder is only written when there is no Hungarian translation at all.
     */
    private static void setTranslations(JsonObject actProp, Map<String, String> hunTranslations, Map<String, String> enTranslations) {
        String dftName = getJsonElement(actProp, "schema:name").getAsString().replace(":", ".");
        String titleKey = String.format("datasetfieldtype.%1$s.title", dftName);
        String descriptionKey = String.format("datasetfieldtype.%1$s.description", dftName);

        //Label
        String enLabel = actProp.has("skos:prefLabel")
                ? getJsonElement(actProp, "skos:prefLabel").getAsString()
                : getJsonElement(actProp, "schema:name").getAsString();
        enTranslations.put(titleKey, enLabel);
        setHunTranslation(hunTranslations, titleKey, getHunText(actProp, "hunLabel"), enLabel);

        // Help text / tip
        String description = getJsonElement(actProp, "schema:description").getAsString();
        enTranslations.put(descriptionKey, description);
        setHunTranslation(hunTranslations, descriptionKey, getHunText(actProp, "hunDescription"), description);
    }

    private static void setHunTranslation(Map<String, String> hunTranslations, String key, String templateHunText, String enText) {
        if (templateHunText != null) {
            hunTranslations.put(key, templateHunText);
        } else if (!isRealHunTranslation(hunTranslations.get(key))) {
            hunTranslations.put(key, enText + HUN_PLACEHOLDER_SUFFIX);
        }
    }

    /**
     * Appended to the English text when there is no Hungarian translation.
     */
    public static final String HUN_PLACEHOLDER_SUFFIX = " (magyarul)";

    private static final Locale HUN_LOCALE = Locale.forLanguageTag("hu");

    /**
     * False for null, blank and "(magyarul)" placeholder values.
     */
    public static boolean isRealHunTranslation(String value) {
        return value != null && !value.isBlank() && !value.endsWith(HUN_PLACEHOLDER_SUFFIX);
    }

    /**
     * The Hungarian text in the given property of a CEDAR template object, or null if it is missing, blank, a
     * placeholder or the same as the English text. TsvToCedarTemplate used to write the English text as
     * hunLabel/hunDescription when the hu bundle had no translation, so such values are not translations.
     */
    public static String getHunText(JsonObject obj, String property) {
        String text = getStringProperty(obj, property);
        if (!isRealHunTranslation(text)) {
            return null;
        }
        String englishText = switch (property) {
            case "hunLabel" -> Optional.ofNullable(getStringProperty(obj, "skos:prefLabel"))
                    .orElse(getStringProperty(obj, "schema:name"));
            case "hunDescription" -> getStringProperty(obj, "schema:description");
            case "hunName" -> getStringProperty(obj, "schema:name");
            default -> null;
        };
        return text.equals(englishText) ? null : text;
    }

    private static String getStringProperty(JsonObject obj, String property) {
        JsonElement value = obj.get(property);
        return value == null || !value.isJsonPrimitive() ? null : value.getAsString();
    }

    /**
     * Looks up key in the Hungarian bundle of the metadata block (the language pack). Returns null if the
     * hu bundle does not define the key itself: values inherited from the English base bundle and
     * "(magyarul)" placeholders don't count as translations.
     */
    public static String getHunTranslationFromBundle(String metadataBlockName, String key) {
        if (metadataBlockName == null || metadataBlockName.isBlank() || key == null) {
            return null;
        }
        try {
            String value = getOwnBundleValue(BundleUtil.getResourceBundle(metadataBlockName, HUN_LOCALE), key);
            return isRealHunTranslation(value) ? value : null;
        } catch (MissingResourceException ex) {
            return null;
        }
    }

    /**
     * The value of key defined in this bundle itself, without falling back to its parent bundles.
     * Returns null if the bundle is not for the hu language (e.g. there is no hu file and Java fell back to another locale).
     */
    private static String getOwnBundleValue(ResourceBundle bundle, String key) {
        if (!(bundle instanceof PropertyResourceBundle propertyBundle)
                || !HUN_LOCALE.getLanguage().equals(bundle.getLocale().getLanguage())) {
            return null;
        }
        Object value = propertyBundle.handleGetObject(key);
        return value instanceof String text ? text : null;
    }

    /**
     * Adds {@code hunName}/{@code hunLabel}/{@code hunDescription} from the language pack wherever the template
     * has none (or only a placeholder). Existing Hungarian texts in the template are kept.
     *
     * @return the template JSON with the translations added
     */
    public static String addMissingHunTranslations(String templateJson, String metadataBlockName) {
        return fillMissingHunTranslations(templateJson, metadataBlockName).json();
    }

    /**
     * The resource JSON with the missing Hungarian texts added, and how many were added.
     */
    public record HunFillResult(String json, int added) {}

    /**
     * Like {@link #addMissingHunTranslations(String, String)}, and also works for a standalone template element:
     * its top-level object gets {@code hunLabel}/{@code hunDescription} of its dataset field type, not the
     * {@code hunName}/{@code hunDescription} of the metadata block.
     */
    public static HunFillResult fillMissingHunTranslations(String resourceJson, String metadataBlockName) {
        JsonObject resource = new Gson().fromJson(resourceJson, JsonObject.class);
        int added = 0;
        String type = getStringProperty(resource, "@type");
        if (type != null && type.endsWith("TemplateElement")) {
            added += fillFieldHunTexts(resource, metadataBlockName);
        } else {
            added += fillHunText(resource, "hunName", metadataBlockName, "metadatablock.displayName") ? 1 : 0;
            added += fillHunText(resource, "hunDescription", metadataBlockName, "metadatablock.description") ? 1 : 0;
        }
        added += addMissingHunTranslationsToProperties(resource, metadataBlockName);
        // serializeNulls: CEDAR requires keys like pav:createdOn on embedded fields even when they are null,
        // and Gson drops null members by default, so CEDAR would reject the template
        Gson gson = new GsonBuilder().setPrettyPrinting().serializeNulls().disableHtmlEscaping().create();
        return new HunFillResult(gson.toJson(resource), added);
    }

    private static int fillFieldHunTexts(JsonObject prop, String metadataBlockName) {
        JsonElement schemaName = prop.get("schema:name");
        if (schemaName == null || !schemaName.isJsonPrimitive()) {
            return 0;
        }
        String dftName = schemaName.getAsString().replace(":", ".");
        int added = fillHunText(prop, "hunLabel", metadataBlockName, "datasetfieldtype." + dftName + ".title") ? 1 : 0;
        added += fillHunText(prop, "hunDescription", metadataBlockName, "datasetfieldtype." + dftName + ".description") ? 1 : 0;
        return added;
    }

    private static int addMissingHunTranslationsToProperties(JsonObject container, String metadataBlockName) {
        JsonObject properties = container.getAsJsonObject("properties");
        JsonElement order = getJsonElement(container, "_ui.order");
        if (properties == null || order == null || !order.isJsonArray()) {
            return 0;
        }
        int added = 0;
        for (JsonElement propNameElement : order.getAsJsonArray()) {
            JsonElement propElement = properties.get(propNameElement.getAsString());
            if (propElement == null || !propElement.isJsonObject()) {
                continue;
            }
            JsonObject prop = propElement.getAsJsonObject();
            if (prop.has("items") && prop.get("items").isJsonObject()) {
                prop = prop.getAsJsonObject("items");
            }
            JsonElement schemaName = prop.get("schema:name");
            if (schemaName == null || !schemaName.isJsonPrimitive()) {
                continue;
            }
            added += fillFieldHunTexts(prop, metadataBlockName);
            if (prop.has("properties")) {
                added += addMissingHunTranslationsToProperties(prop, metadataBlockName);
            }
        }
        return added;
    }

    /**
     * @return true if a translation was added
     */
    private static boolean fillHunText(JsonObject obj, String property, String metadataBlockName, String bundleKey) {
        if (getHunText(obj, property) != null) {
            return false;
        }
        String translation = getHunTranslationFromBundle(metadataBlockName, bundleKey);
        if (translation == null || translation.equals(getStringProperty(obj, property))) {
            return false;
        }
        obj.addProperty(property, translation);
        return true;
    }

    protected MetadataBlock findMetadataBlock(Long id)  {
        return metadataBlockSvc.findById(id);
    }
    protected MetadataBlock findMetadataBlock(String idtf) throws NumberFormatException {
        return metadataBlockSvc.findByName(idtf);
    }

    @TransactionAttribute(TransactionAttributeType.REQUIRES_NEW)
    public void updateMetadataBlockInNewTransaction(String dvIdtf, String metadataBlockName) throws Exception {
        // Initial delay in milliseconds
        int delay = 2000;
        int maxDelay = 15000;
        // Maximum number of retries
        int maxRetries = 8;
        Exception lastException = null;
        
        for (int attempt = 0; attempt < maxRetries; attempt++) {
            try {
                // Wait before checking - exponential backoff
                Thread.sleep(delay);
                
                // This runs in a new transaction, after previous ones are committed
                MetadataBlock verifiedMdb = metadataBlockService.findByName(metadataBlockName);
                if (verifiedMdb == null) {
                    logger.warning("Attempt " + (attempt+1) + ": Metadata block not found yet. Retrying in " + delay + "ms...");
                    delay = Math.min(delay * 2, maxDelay);
                    continue;
                }
                
                if (verifiedMdb.getDatasetFieldTypes() == null || verifiedMdb.getDatasetFieldTypes().isEmpty()) {
                    logger.warning("Attempt " + (attempt+1) + ": Dataset field types not found yet. Retrying in " + delay + "ms...");
                    delay = Math.min(delay * 2, maxDelay);
                    continue;
                }
                
                // If we got here, verification succeeded
                logger.info("Successfully verified metadata block and dataset field types on attempt " + (attempt+1));
                
                // Update the metadata block
                updateMetadataBlock(dvIdtf, metadataBlockName);
                return; // Success - exit the method
                
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for database operations to complete", ie);
            } catch (Exception e) {
                lastException = e;
                logger.warning("Attempt " + (attempt+1) + " failed: " + e.getMessage());
                delay = Math.min(delay * 2, maxDelay);
            }
        }
        
        // If we get here, all retries failed
        throw new RuntimeException("Failed to update metadata block after " + maxRetries + " attempts", lastException);
    }

    public String createOrUpdateMdbFromCedarTemplate(String dvIdtf, String templateJson, boolean skipUpload) throws JsonProcessingException, CedarTemplateErrorsException
    {
        return createOrUpdateMdbFromCedarTemplate(dvIdtf, templateJson, skipUpload, new ArrayList<>());
    }

    public String createOrUpdateMdbFromCedarTemplate(String dvIdtf, String templateJson, boolean skipUpload,
                                                     List<ControlledVocabularyPruner.Result> prunedVocabularies) throws JsonProcessingException, CedarTemplateErrorsException
    {
        String mdbTsv;
        List<String> lines;
        Set<String> overridePropNames = new HashSet<>();

        try {
            CedarTemplateErrors cedarTemplateErrors = validateCedarResource(templateJson, false, true);
            if (!(cedarTemplateErrors.unprocessableElements.isEmpty() && cedarTemplateErrors.invalidNames.isEmpty() && cedarTemplateErrors.errors.isEmpty())) {
                throw new CedarTemplateErrorsException(cedarTemplateErrors);
            }
            if (!cedarTemplateErrors.incompatiblePairs.isEmpty()) {
                overridePropNames = cedarTemplateErrors.incompatiblePairs.keySet();
            }

            // At this point we must have schema:identifier
            String metadataBlockName = new ObjectMapper().readTree(templateJson).get("schema:identifier").textValue();

            // Templates from CEDAR may lack Hungarian texts. Fill them from the language pack, so the stored
            // template (cedarDefinition) and the generated hu bundle get the real translations, not placeholders.
            templateJson = addMissingHunTranslations(templateJson, metadataBlockName);

            mdbTsv =convertTemplateToDvMdb(templateJson, overridePropNames);
            lines = List.of(mdbTsv.split("\n"));
            if (!skipUpload) {
                // Load dataset fields
                MetadataBlock newMdb = loadDatasetFields(lines, metadataBlockName, templateJson, prunedVocabularies);
                
                // Process any incompatible pairs if needed
                if (!cedarTemplateErrors.incompatiblePairs.isEmpty()) {
                    cedarTemplateErrors.incompatiblePairs.values().forEach(override -> override.setMetadataBlock(newMdb));
                    arpMetadataBlockServiceBean.save(new ArrayList<>(cedarTemplateErrors.incompatiblePairs.values()));
                }
                updateMetadataBlock(dvIdtf, metadataBlockName);
                
                String langDirPath = System.getProperty("dataverse.lang.directory");
                if (langDirPath != null) {
                    Map<String, String> hunTranslations =  loadTranslationsFromBundle(langDirPath, metadataBlockName, "hu");
                    Map<String, String> enTranslations =  loadTranslationsFromBundle(langDirPath, metadataBlockName, "en");
                    
                    // Update with translations from templateJson
                    collectTranslations(templateJson, "/properties", hunTranslations, enTranslations);

                    saveTranslationsToBundle(langDirPath, metadataBlockName, "hu", hunTranslations);
                    saveTranslationsToBundle(langDirPath, metadataBlockName, "en", enTranslations);
                    
                    // Force reloading language bundles/
                    ResourceBundle.clearCache();
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
            logger.log(Level.SEVERE, "Updating metadatablock "+""+" from CEDAR template failed", e);
            throw new RuntimeException(e);
        }

        return mdbTsv;
    }
    
    private Map<String, String> loadTranslationsFromBundle(String langDirPath, String metadataBlockName, String locale) throws IOException {
        String propFileName = "en".equals(locale) ? metadataBlockName + ".properties" : metadataBlockName + "_" + locale + ".properties";
        
        // Make sure the property file exists
        Path path = Paths.get(langDirPath+System.getProperty("file.separator")+propFileName);
        if (!Files.exists(path)) {
            Files.createFile(path);
            ResourceBundle.clearCache();
        }

        ResourceBundle resourceBundle = BundleUtil.getResourceBundle(metadataBlockName, Locale.forLanguageTag(locale));

        // Load with current translations. For hu only keep the keys the hu file itself defines: getKeys() also
        // returns the keys of the English base bundle, and copying those would save English texts as translations.
        Map<String, String> translations = new TreeMap<>();
        Enumeration<String> keys = resourceBundle.getKeys();
        while (keys.hasMoreElements()) {
            String key = keys.nextElement();
            String value = "hu".equals(locale) ? getOwnBundleValue(resourceBundle, key) : resourceBundle.getString(key);
            if (value != null) {
                translations.put(key, value);
            }
        }
        
        return translations;
    }
    
    private void saveTranslationsToBundle(String langDirPath, String metadataBlockName, String locale, Map<String, String> translations) throws IOException {
        String propFileName = "en".equals(locale) ? metadataBlockName + ".properties" : metadataBlockName + "_" + locale + ".properties";
        
        // Convert back to properties file format
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : translations.entrySet()) {
            sb.append(entry.getKey()).append('=').append(entry.getValue()).append('\n');
        }

        FileWriter writer = new FileWriter(langDirPath + "/" + propFileName);
        writer.write(sb.toString());
        writer.close();
    }

    public void syncMetadataBlockWithCedar(ArpInitialSetupParams.MdbParam mdbParam, ExportToCedarParams cedarParams, boolean forceNamespaceUri) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            String cedarDomain = cedarParams.cedarDomain;

            if (cedarDomain == null || cedarDomain.isBlank()){
                cedarDomain = arpConfig.get("arp.cedar.domain");
            }
            cedarParams.cedarDomain = cedarDomain;

            var mdb = metadataBlockService.findByName(mdbParam.name);
            var actualUuid = mdbParam.cedarUuid != null ? mdbParam.cedarUuid : generateNamedUuid(mdbParam.name);

            JsonObject existingTemplate = getCedarTemplateForMdb(mdbParam.name);
            JsonNode cedarTemplate = mapper.readTree(tsvToCedarTemplate(exportMdbAsTsv(mdb.getName()), true, existingTemplate, forceNamespaceUri).toString());
            String templateJson = exportTemplateToCedar(cedarTemplate, actualUuid, cedarParams);
            createOrUpdateMdbFromCedarTemplate("root", templateJson, false);
        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException("Syncing metadatablock '"+mdbParam.name+"' with CEDAR failed: "+e.getLocalizedMessage(),  e);
        }
    }

    public JsonObject getDefaultDescriboProfileFileClass(String language) {
        if (language.equals("hu")) {
            return fileClassHu;
        }
        return fileClassEn;
    }

    public JsonObject getHasPartInput(String language) {
        var hasPartInput = new JsonObject();
        hasPartInput.addProperty("id", "https://schema.org/hasPart");
        hasPartInput.addProperty("name", "hasPart");
        if (language.equals("hu")) {
            hasPartInput.addProperty("label", "Tartalma");
            hasPartInput.addProperty("help", "Adatcsomag fájljai és al-adatcsomagjai");

        }
        else {
            hasPartInput.addProperty("label", "Has Part");
            hasPartInput.addProperty("help", "Part of a Dataset");
        }
        hasPartInput.addProperty("multiple", "true");
        var typeVals = new JsonArray();
        typeVals.add("Dataset");
        typeVals.add("File");
        hasPartInput.add("type", typeVals);
        return hasPartInput;
    }

    public JsonObject getLicenseInput(String language) {
        var licenceInput = new JsonObject();
        licenceInput.addProperty("id", "https://schema.org/license");
        licenceInput.addProperty("name", "license");
        if (language.equals("hu")) {
            licenceInput.addProperty("label", "Licensz");
            licenceInput.addProperty("help", "Licenszdokumentum, amely erre a tartalomra vonatkozik, általában URL-lel jelezve");

        }
        else {
            licenceInput.addProperty("label", "License");
            licenceInput.addProperty("help", "A license document that applies to this content, typically indicated by URL");
        }
        licenceInput.addProperty("readonly", "true");
        licenceInput.addProperty("type", "URL");
        return licenceInput;
    }

    public JsonObject getDatePublishedInput(String language) {
        var datePublished = new JsonObject();
        datePublished.addProperty("id", "https://schema.org/datePublished");
        datePublished.addProperty("name", "datePublished");
        if (language.equals("hu")) {
            datePublished.addProperty("label", "Publikálás dátuma");
            datePublished.addProperty("help", "A publikálás dátuma");

        }
        else {
            datePublished.addProperty("label", "Date published");
            datePublished.addProperty("help", "Date of publication.");
        }
        datePublished.addProperty("readonly", "true");
        datePublished.addProperty("type", "Date");
        return datePublished;
    }

    public String convertCedarTemplateIdToW3id(String schemaId) {
        // https://repo.arp.orgx/templates/33677b82-7973-3e4c-b09d-b5189e095627
        // -->
        // https://w3id.org/arp/localdev/schema/33677b82-7973-3e4c-b09d-b5189e095627
        String w3IdBase = arpConfig.get("arp.w3id.base");
        String cedarDomain = arpConfig.get("arp.cedar.domain");
        String uuid = schemaId.substring(schemaId.indexOf("templates/") + "templates/".length());
        return w3IdBase+"/schema/"+uuid;
    }

    public String convertW3idToCedarTemplateId(String w3Id) {
        // https://w3id.org/arp/localdev/schema/33677b82-7973-3e4c-b09d-b5189e095627
        // -->
        // https://repo.arp.orgx/templates/33677b82-7973-3e4c-b09d-b5189e095627
        String w3IdBase = arpConfig.get("arp.w3id.base");
        String cedarDomain = arpConfig.get("arp.cedar.domain");
        String uuid = w3Id.substring(w3Id.indexOf("schema/") + "schema/".length());
        return "https://repo."+cedarDomain+"/templates/"+uuid;

    }

    public String getCurrentUserApiKey(DataverseSession session) {
        User user = session.getUser();
        if (user instanceof AuthenticatedUser) {
            var token = authService.getValidApiTokenForUser((AuthenticatedUser) user);
            return token.getTokenString();
        } else if (user instanceof PrivateUrlUser) {
            PrivateUrlUser privateUrlUser = (PrivateUrlUser) user;
            PrivateUrl privUrl = privateUrlService.getPrivateUrlFromDatasetId(privateUrlUser.getDatasetId());
            ApiToken apiToken = new ApiToken();
            apiToken.setTokenString(privUrl.getToken());
            return apiToken.getTokenString();
        }
        return null;
    }
    
    public boolean hasExternalValues(JsonObject cedarFieldTemplate) {
        return JsonHelper.hasJsonElement(cedarFieldTemplate, "_valueConstraints.branches")
                && !JsonHelper.getJsonArray(cedarFieldTemplate, "_valueConstraints.branches").isEmpty()
                || JsonHelper.hasJsonElement(cedarFieldTemplate, "_valueConstraints.valueSets")
                && !JsonHelper.getJsonArray(cedarFieldTemplate, "_valueConstraints.valueSets").isEmpty()
                || JsonHelper.hasJsonElement(cedarFieldTemplate, "_valueConstraints.classes")
                && !JsonHelper.getJsonArray(cedarFieldTemplate, "_valueConstraints.classes").isEmpty()
                || JsonHelper.hasJsonElement(cedarFieldTemplate, "_valueConstraints.ontologies")
                && !JsonHelper.getJsonArray(cedarFieldTemplate, "_valueConstraints.ontologies").isEmpty();
    }

    public String extractFileFromZip(ByteArrayInputStream processedZipStream, String fileName) throws IOException {
        try (ZipInputStream zis = new ZipInputStream(processedZipStream)) {
            ZipEntry entry;
            while ((entry = zis.getNextEntry()) != null) {
                if (entry.getName().contains(fileName)) {
                    return new String(zis.readAllBytes(), StandardCharsets.UTF_8);
                }
            }
        }
        return null; // file not found
    }

    public JsonObject getFileClassEn() {
        return fileClassEn;
    }

    // This function works like the on in the FileDownloadHelper, but without caching and without JSF scope requirement
    public boolean canDownloadFile(FileMetadata fileMetadata, DataverseRequest request) {
        if (fileMetadata == null){
            return false;
        }

        if ((fileMetadata.getId() == null) || (fileMetadata.getDataFile().getId() == null)){
            return false;
        }

        boolean isRestrictedFile = fileMetadata.isRestricted() || fileMetadata.getDataFile().isRestricted();
        if (fileMetadata.getDatasetVersion().isDeaccessioned()) {
            return this.doesSessionUserHavePermission(Permission.EditDataset, fileMetadata, request.getUser());
        }

        if (!isRestrictedFile && !FileUtil.isActivelyEmbargoed(fileMetadata)){
            return true;
        }

        // See if the DataverseRequest, which contains IP Groups, has permission to download the file.
        if (permissionService.requestOn(request, fileMetadata.getDataFile()).has(Permission.DownloadFile)) {
            logger.fine("The DataverseRequest (User plus IP address) has access to download the file.");
            return true;
        }

        return false;
    }

    // This function works like the on in the FileDownloadHelper, but without caching and without JSF scope requirement
    public boolean doesSessionUserHavePermission(Permission permissionToCheck, FileMetadata fileMetadata, User user){
        if (permissionToCheck == null){
            return false;
        }

        DvObject objectToCheck = null;

        if (permissionToCheck.equals(Permission.EditDataset)){
            objectToCheck = fileMetadata.getDatasetVersion().getDataset();
        } else if (permissionToCheck.equals(Permission.DownloadFile)){
            objectToCheck = fileMetadata.getDataFile();
        }

        if (objectToCheck == null){
            return false;
        }

        return permissionService.userOn(user, objectToCheck).has(permissionToCheck);
    }

}