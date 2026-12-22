package de.jlo.talendcomp.camunda;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.SocketTimeoutException;
import java.net.URL;

import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.AuthCache;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.auth.BasicScheme;
import org.apache.http.impl.client.BasicAuthCache;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;

public class HttpClient {
	
	private static Logger LOG = LoggerFactory.getLogger(HttpClient.class);
	private int statusCode = 0;
	private String statusMessage = null;
	private int maxRetriesInCaseOfErrors = 0;
	private int currentAttempt = 0;
	private long waitMillisAfterError = 1000l;
	private CloseableHttpClient closableHttpClient = null;
	private HttpClientContext context = null;
	private boolean retryAfterReadTimeout = true;
	
	/**
	 * Error answer of the server (HTTP status above 300).
	 */
	public static class HttpStatusException extends Exception {
		
		private static final long serialVersionUID = 1L;
		private final int statusCode;
		
		public HttpStatusException(int statusCode, String message) {
			super(message);
			this.statusCode = statusCode;
		}
		
		public int getStatusCode() {
			return statusCode;
		}
		
	}
	
	public HttpClient(String urlStr, String user, String password, int timeout, int socketTimeout) throws Exception {
		closableHttpClient = createCloseableClient(urlStr, user, password, timeout, socketTimeout);
	}
	
	private HttpEntity buildEntity(JsonNode node) throws UnsupportedEncodingException {
		if (node != null && node.isNull() == false && node.isMissingNode() == false) {
			HttpEntity entity = new StringEntity(node.toString(), "UTF-8");
			return entity;
		} else {
			return null;
		}
	}

	private String execute(HttpPost request, boolean expectResponse) throws Exception {
		String responseContent = "";
		currentAttempt = 0;
		for (currentAttempt = 0; currentAttempt <= maxRetriesInCaseOfErrors; currentAttempt++) {
			if (Thread.currentThread().isInterrupted()) {
				break;
			}
            CloseableHttpResponse httpResponse = null;
            try {
            	if (context != null) {
                	httpResponse = closableHttpClient.execute(request, context);
            	} else {
                	httpResponse = closableHttpClient.execute(request);
            	}
            	statusCode = httpResponse.getStatusLine().getStatusCode();
            	statusMessage = httpResponse.getStatusLine().getReasonPhrase();
            	responseContent = "";
            	if (httpResponse.getEntity() != null) {
                	responseContent = EntityUtils.toString(httpResponse.getEntity(), "UTF-8");
            	}
            	try {
                	httpResponse.close();
                	httpResponse = null;
            	} catch (Exception ce) {
            		// ignore
            	}
            	// check the status first: an error answer can have no body (e.g. 401)
            	if (statusCode > 300) {
            		throw new HttpStatusException(statusCode, "Got status-code: " + statusCode + ", reason-phrase: " + statusMessage + ", response: " + responseContent);
            	}
            	if (expectResponse && Util.isEmpty(responseContent)) {
            		throw new Exception("Empty response received. Status-code: " + statusCode);
            	}
            	break;
            } catch (Throwable e) {
            	if (currentAttempt < maxRetriesInCaseOfErrors && isRetryable(e)) {
                	// this can happen, we try it again
                	LOG.warn("POST request: " + request.getURI() + " failed (" + (currentAttempt + 1) + ". attempt, " + (maxRetriesInCaseOfErrors - currentAttempt) + " retries left). \n   Payload: " + (request.getEntity() != null ? EntityUtils.toString(request.getEntity()) : "") + "\n   Waiting " + waitMillisAfterError + "ms and retry request.", e);
                	Thread.sleep(waitMillisAfterError);
            	} else {
//                	LOG.error("POST request: " + request.getURI() + " failed (No retry left, max: " + maxRetriesInCaseOfErrors + "). \n   Payload: " + EntityUtils.toString(request.getEntity()), e);
                	String reason = isRetryable(e) ? "No retry left, max: " + maxRetriesInCaseOfErrors + "." : "Not repeated: " + e.getMessage();
                	throw new Exception("POST request: " + request.getURI() + " failed. " + reason + "\n   Payload: " + (request.getEntity() != null ? EntityUtils.toString(request.getEntity()) : ""), e);
            	}
            } finally {
            	if (httpResponse != null) {
                	try {
                    	httpResponse.close();
                	} catch (Exception ce) {
                		// ignore
                	}
            	}
            }
		} // for
        return responseContent;
	}

	/**
	 * Decides whether a failed request is repeated.
	 * Client errors (HTTP 4xx) are refused on purpose by the server and are not repeated,
	 * except 408 (request timeout) and 429 (too many requests).
	 * A read timeout is only repeated if retryAfterReadTimeout is set, because the server
	 * may have processed the request already.
	 */
	private boolean isRetryable(Throwable e) {
		if (e instanceof HttpStatusException) {
			int code = ((HttpStatusException) e).getStatusCode();
			if (code >= 400 && code < 500 && code != 408 && code != 429) {
				return false;
			}
		}
		if (e instanceof SocketTimeoutException && retryAfterReadTimeout == false) {
			return false;
		}
		return true;
	}

	public String post(String urlStr, JsonNode node, boolean expectResponse) throws Exception {
		if (LOG.isDebugEnabled()) {
			LOG.debug("POST " + urlStr + " body: " + node);
		}
        HttpPost request = new HttpPost(urlStr);
        request.getConfig();
        if (node != null) {
            request.setEntity(buildEntity(node));
            request.addHeader("Connection", "Keep-Alive");
            request.addHeader("Accept", "application/json");
            request.addHeader("Content-Type", "application/json;charset=UTF-8");
            request.addHeader("Keep-Alive", "timeout=5, max=0");
        }
        return execute(request, expectResponse);
	}

	private CloseableHttpClient createCloseableClient(String urlStr, String user, String password, int timeout, int socketTimeout) throws Exception {
        CredentialsProvider credsProvider = new BasicCredentialsProvider();
        if (closableHttpClient == null) {
            if (user != null && user.trim().isEmpty() == false) {
        		URL url = new URL(urlStr);
                credsProvider.setCredentials(
                        AuthScope.ANY,
                        new UsernamePasswordCredentials(user, password));
                RequestConfig requestConfig = RequestConfig.custom()
                        .setSocketTimeout(socketTimeout + 100)
                        .setConnectTimeout(timeout)
                        .setConnectionRequestTimeout(timeout)
                        .setRedirectsEnabled(true)
                        .setRelativeRedirectsAllowed(false)
                        .setAuthenticationEnabled(true)
                        .build();
                AuthCache authCache = new BasicAuthCache();
                HttpHost httpHost = new HttpHost(url.getHost(), url.getPort(), url.getProtocol());
                authCache.put(httpHost, new BasicScheme());
                context = HttpClientContext.create();
                context.setCredentialsProvider(credsProvider);
                context.setAuthCache(authCache);
                CloseableHttpClient client = HttpClients.custom()
                        .setDefaultCredentialsProvider(credsProvider)
                        .setDefaultRequestConfig(requestConfig)
                        .build();
            	closableHttpClient = client;
                return client;
            } else {
                RequestConfig requestConfig = RequestConfig.custom()
                        .setSocketTimeout(socketTimeout + 100)
                        .setConnectTimeout(timeout)
                        .setConnectionRequestTimeout(timeout)
                        .setRedirectsEnabled(true)
                        .setRelativeRedirectsAllowed(true)
                        .build();
                CloseableHttpClient client = HttpClients.custom()
                        .setDefaultRequestConfig(requestConfig)
                        .build();
            	closableHttpClient = client;
                return client;
            }
        } else {
        	return closableHttpClient;
        }
	}

	public int getStatusCode() {
		return statusCode;
	}

	public String getStatusMessage() {
		return statusMessage;
	}

	public int getMaxRetriesInCaseOfErrors() {
		return maxRetriesInCaseOfErrors;
	}

	public void setMaxRetriesInCaseOfErrors(Integer maxRetriesInCaseOfErrors) {
		if (maxRetriesInCaseOfErrors != null) {
			this.maxRetriesInCaseOfErrors = maxRetriesInCaseOfErrors;
		}
	}

	public boolean isRetryAfterReadTimeout() {
		return retryAfterReadTimeout;
	}

	public void setRetryAfterReadTimeout(boolean retryAfterReadTimeout) {
		this.retryAfterReadTimeout = retryAfterReadTimeout;
	}

	public int getCurrentAttempt() {
		return currentAttempt;
	}

	public long getWaitMillisAfterError() {
		return waitMillisAfterError;
	}

	public void setWaitMillisAfterError(Long waitMillisAfterError) {
		if (waitMillisAfterError != null) {
			this.waitMillisAfterError = waitMillisAfterError;
		}
	}

	public void close() {
		if (closableHttpClient != null) {
			try {
				closableHttpClient.close();
			} catch (IOException e) {
				// ignore
			}
		}
	}

	public CloseableHttpClient getClosableHttpClient() {
		return closableHttpClient;
	}

	public void setClosableHttpClient(CloseableHttpClient closableHttpClient) {
		this.closableHttpClient = closableHttpClient;
	}

}
