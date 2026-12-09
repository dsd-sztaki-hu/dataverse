package edu.harvard.iq.dataverse.api.auth.doubles;

import jakarta.ws.rs.core.UriInfo;

import static edu.harvard.iq.dataverse.api.auth.ApiKeyAuthMechanism.DATAVERSE_API_KEY_REQUEST_HEADER_NAME;

public class ApiKeyContainerRequestTestFake extends ContainerRequestTestFake {

    private final String apiKey;
    private final UriInfo uriInfo;
    private final String method;

    public ApiKeyContainerRequestTestFake(String apiKey, String path) {
        this(apiKey, path, "GET");
    }

    public ApiKeyContainerRequestTestFake(String apiKey, String path, String method) {
        this.apiKey = apiKey;
        this.uriInfo = new ApiKeyUriInfoTestFake(apiKey, path);
        this.method = method;
    }

    @Override
    public String getMethod() {
        return method;
    }

    @Override
    public UriInfo getUriInfo() {
        return uriInfo;
    }

    @Override
    public String getHeaderString(String s) {
        if (s.equals(DATAVERSE_API_KEY_REQUEST_HEADER_NAME)) {
            return this.apiKey;
        }
        return null;
    }
}
