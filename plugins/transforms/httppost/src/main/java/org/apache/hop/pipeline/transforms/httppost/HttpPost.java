/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.httppost;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.UnsupportedEncodingException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.auth.AuthCache;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.entity.UrlEncodedFormEntity;
import org.apache.hc.client5.http.entity.mime.MultipartEntityBuilder;
import org.apache.hc.client5.http.impl.auth.BasicAuthCache;
import org.apache.hc.client5.http.impl.auth.BasicScheme;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.hc.core5.net.URLEncodedUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.io.CountingOutputStream;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.CredentialRedactor;
import org.apache.hop.core.util.HttpClientManager;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageHttpIoEmitter;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.lineage.model.HttpDirection;
import org.apache.hop.lineage.model.HttpLineagePayload;
import org.apache.hop.metadata.rest.RestConnection;
import org.apache.hop.metadata.rest.client.RestAuthenticator;
import org.apache.hop.metadata.rest.client.RestClientFactory;
import org.apache.hop.metadata.rest.client.RestClientSettings;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.json.simple.JSONObject;

/** Make a HTTP Post call */
public class HttpPost extends BaseTransform<HttpPostMeta, HttpPostData> {

  private static final Class<?> PKG = HttpPostMeta.class;

  private static final String CONTENT_TYPE = "Content-type";
  private static final String CONTENT_TYPE_TEXT_XML = "text/xml";
  private static final String PKG_HEADER_VALUE = "HTTPPOST.Log.HeaderValue";
  private static final String PKG_ERROR_FINDING_FIELD = "HTTPPOST.Log.ErrorFindingField";

  public HttpPost(
      TransformMeta transformMeta,
      HttpPostMeta meta,
      HttpPostData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @VisibleForTesting
  Object[] callHttpPOST(Object[] rowData) throws HopException {
    // get dynamic url ?
    if (meta.isUrlInField()) {
      data.realUrl = data.inputRowMeta.getString(rowData, data.indexOfUrlField);
      if (data.restConnection != null) {
        data.realUrl =
            RestConnection.resolveAgainstBase(
                resolve(data.restConnection.getBaseUrl()), data.realUrl);
      }
    }
    final var lineageEnabled = LineageSinkRoutes.isEnabled(this);
    long lineageStart = lineageEnabled ? System.currentTimeMillis() : 0L;
    long volIn0 = dataVolumeIn != null ? dataVolumeIn : 0L;
    long volOut0 = dataVolumeOut != null ? dataVolumeOut : 0L;
    String urlLineage = data.realUrl;
    URI uri = null;
    Integer lineageStatus = null;
    boolean lineageOk = false;
    String lineageErr = null;
    // Prepare HTTP POST
    try {
      if (isDetailed()) {
        logDetailed(
            BaseMessages.getString(
                PKG, "HTTPPOST.Log.ConnectingToURL", CredentialRedactor.redact(data.realUrl)));
      }
      URIBuilder uriBuilder = new URIBuilder(data.realUrl);
      uri = uriBuilder.build();
      if (lineageEnabled) {
        urlLineage = uri.toString();
      }
      org.apache.hc.client5.http.classic.methods.HttpPost post =
          new org.apache.hc.client5.http.classic.methods.HttpPost(uri);

      MultipartEntityBuilder multipart = null;
      boolean useMultipart = meta.isPostAFile() || meta.isMultipartupload();

      if (useMultipart) {
        multipart = MultipartEntityBuilder.create();
      }
      // add HttpPost headers
      addHttpHeaders(post, rowData);
      // The connection's authentication and static headers come after the transform's own
      // headers, so a header set here wins over a static one, and before the default content
      // type, so a static Content-Type wins over that default.
      addConnectionAuthentication(post, uri);
      addDefaultContentType(post);
      // QUERY PARAMETERS
      addQueryParams(post, rowData);
      // BODY PARAMETERS
      addBodyParams(post, rowData, multipart);
      // Set request entity?
      addBodyFileParam(post, rowData, multipart);
      addBodyParamsAfter(post, multipart);
      collectRequestBytes(post.getEntity());

      // Execute request
      Object[] newRow = null;
      if (rowData != null) {
        newRow = rowData.clone();
      }
      CloseableHttpResponse httpResponse = null;
      try {
        // used for calculating the responseTime
        long startTime = System.currentTimeMillis();

        // Origin host for routing + preemptive Basic auth cache (proxy is on the client, not here).
        HttpHost target = HttpClientManager.createHttpHost(uri);
        CloseableHttpClient httpClient = httpClient(target);

        HttpClientContext localContext = HttpClientContext.create();
        if (data.restConnection == null && StringUtils.isNotBlank(data.realHttpLogin)) {
          AuthCache authCache = new BasicAuthCache();
          BasicScheme basicAuth = new BasicScheme();
          char[] passwordChars =
              data.realHttpPassword != null ? data.realHttpPassword.toCharArray() : new char[0];
          basicAuth.initPreemptive(
              new UsernamePasswordCredentials(data.realHttpLogin, passwordChars));
          authCache.put(target, basicAuth);
          localContext.setAuthCache(authCache);
        }

        httpResponse = httpClient.execute(target, post, localContext);

        int statusCode = requestStatusCode(httpResponse);
        lineageStatus = statusCode;
        // calculate the responseTime
        long responseTime = System.currentTimeMillis() - startTime;

        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG,
                  "HTTPPOST.Log.ResponseTime",
                  responseTime,
                  CredentialRedactor.redact(data.realUrl)));
        }

        // Display status code
        if (isDebug()) {
          logDebug(
              BaseMessages.getString(PKG, "HTTPPOST.Log.ResponseCode", String.valueOf(statusCode)));
        }

        String body;
        String headerString = "";
        switch (statusCode) {
          case HttpURLConnection.HTTP_UNAUTHORIZED:
            throw new HopTransformException(
                BaseMessages.getString(PKG, "HTTPPOST.Exception.Authentication", data.realUrl));
          case -1:
            throw new HopTransformException(
                BaseMessages.getString(PKG, "HTTPPOST.Exception.IllegalStatusCode", data.realUrl));
          case HttpURLConnection.HTTP_NO_CONTENT:
            body = "";
            break;
          default:
            HttpEntity entity = httpResponse.getEntity();
            if (entity != null) {
              body = readResponseBody(entity);
            } else {
              body = "";
            }
            Header[] headers = searchForHeaders(httpResponse);
            // Use request encoding if specified in component to avoid strange response encodings

            JSONObject json = new JSONObject();
            for (Header header : headers) {
              Object previousValue = json.get(header.getName());
              if (previousValue == null) {
                json.put(header.getName(), header.getValue());
              } else if (previousValue instanceof List) {
                List<String> list = (List<String>) previousValue;
                list.add(header.getValue());
              } else {
                ArrayList<String> list = new ArrayList<>();
                list.add((String) previousValue);
                list.add(header.getValue());
                json.put(header.getName(), list);
              }
            }
            headerString = json.toJSONString();
        }

        if (isDebug()) {
          logDebug(
              BaseMessages.getString(
                  PKG, "HTTPPOST.Log.ResponseBody", CredentialRedactor.redact(body)));
        }

        int returnFieldsOffset = data.inputRowMeta.size();
        HttpPostResultField resultField = meta.getFirstResultField();
        if (!Utils.isEmpty(resultField.getName())) {
          newRow = RowDataUtil.addValueData(newRow, returnFieldsOffset, body);
          returnFieldsOffset++;
        }

        if (!Utils.isEmpty(resultField.getCode())) {
          newRow = RowDataUtil.addValueData(newRow, returnFieldsOffset, (long) statusCode);
          returnFieldsOffset++;
        }
        if (!Utils.isEmpty(resultField.getResponseTimeFieldName())) {
          newRow = RowDataUtil.addValueData(newRow, returnFieldsOffset, responseTime);
          returnFieldsOffset++;
        }
        if (!Utils.isEmpty(resultField.getResponseHeaderFieldName())) {
          newRow = RowDataUtil.addValueData(newRow, returnFieldsOffset, headerString);
        }
      } finally {
        if (httpResponse != null) {
          httpResponse.close();
        }
      }
      lineageOk = true;
      return newRow;
    } catch (UnknownHostException uhe) {
      lineageErr = uhe.getMessage();
      throw new HopException(
          BaseMessages.getString(PKG, "HTTPPOST.Error.UnknownHostException", uhe.getMessage()));
    } catch (Exception e) {
      lineageErr = e.getMessage();
      throw new HopException(
          BaseMessages.getString(
              PKG, "HTTPPOST.Error.CanNotReadURL", CredentialRedactor.redact(data.realUrl)),
          e);
    } finally {
      if (lineageEnabled) {
        long reqDelta = (dataVolumeOut != null ? dataVolumeOut : 0L) - volOut0;
        long respDelta = (dataVolumeIn != null ? dataVolumeIn : 0L) - volIn0;
        LineageHttpIoEmitter.emitTransformHttpIo(
            this,
            new HttpLineagePayload(
                HttpDirection.CLIENT,
                "POST",
                urlLineage,
                lineageStatus,
                reqDelta > 0 ? reqDelta : null,
                respDelta > 0 ? respDelta : null,
                System.currentTimeMillis() - lineageStart,
                lineageOk,
                lineageErr));
      }
    }
  }

  void collectRequestBytes(HttpEntity entity) {
    if (entity == null) {
      return;
    }

    long contentLength = entity.getContentLength();
    if (contentLength < 0) {
      try (CountingOutputStream counting =
          new CountingOutputStream(OutputStream.nullOutputStream())) {
        entity.writeTo(counting);
        contentLength = counting.getCount();
      } catch (Exception e) {
        if (isDebug()) {
          logDebug("Unable to determine HTTP POST request size", e);
        }
        return;
      }
    }

    if (contentLength > 0) {
      addDataVolumeOut(contentLength);
    }
  }

  private String readResponseBody(HttpEntity entity) throws Exception {
    byte[] bodyBytes = EntityUtils.toByteArray(entity);
    addDataVolumeIn(bodyBytes.length);

    ByteArrayEntity countedEntity =
        new ByteArrayEntity(bodyBytes, ContentType.APPLICATION_OCTET_STREAM);
    try {
      return EntityUtils.toString(countedEntity);
    } catch (ParseException e) {
      throw new HopException("Unable to parse HTTP response body", e);
    }
  }

  protected int requestStatusCode(CloseableHttpResponse httpResponse) {
    return httpResponse.getCode();
  }

  protected InputStreamReader openStream(String encoding, CloseableHttpResponse httpResponse)
      throws Exception {
    if (!Utils.isEmpty(encoding)) {
      return new InputStreamReader(httpResponse.getEntity().getContent(), encoding);
    } else {
      return new InputStreamReader(httpResponse.getEntity().getContent());
    }
  }

  protected Header[] searchForHeaders(CloseableHttpResponse response) {
    return response.getHeaders();
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] r = getRow(); // Get row from input rowset & set row busy!
    if (r == null) { // no more input to be expected...
      setOutputDone();
      return false;
    }
    if (first) {
      first = false;
      data.inputRowMeta = getInputRowMeta();
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      if (meta.isUrlInField()) {
        if (Utils.isEmpty(meta.getUrlField())) {
          logError(BaseMessages.getString(PKG, "HTTPPOST.Log.NoField"));
          throw new HopException(BaseMessages.getString(PKG, "HTTPPOST.Log.NoField"));
        }

        // cache the position of the field
        if (data.indexOfUrlField < 0) {
          String realUrlfieldName = resolve(meta.getUrlField());
          data.indexOfUrlField = data.inputRowMeta.indexOfValue((realUrlfieldName));
          if (data.indexOfUrlField < 0) {
            // The field is unreachable !
            logError(BaseMessages.getString(PKG, PKG_ERROR_FINDING_FIELD, realUrlfieldName));
            throw new HopException(
                BaseMessages.getString(
                    PKG, "HTTPPOST.Exception.ErrorFindingField", realUrlfieldName));
          }
        }
      }
      HttpPostLookupField lookupField = meta.getFirstLookupField();
      List<HttpPostArgumentField> argumentFields = lookupField.getArgumentField();
      List<HttpPostQuery> queryFields = lookupField.getQueryField();
      // set body parameters
      int nrargs = argumentFields.size();
      if (nrargs > 0) {
        data.useBodyParameters = false;
        data.useHeaderParameters = false;
        data.contentTypeHeaderOverwrite = false;
        int nrheader = 0;
        int nrbody = 0;
        for (int i = 0; i < nrargs; i++) { // split into body / header
          if (argumentFields.get(i).isHeader()) {
            data.useHeaderParameters = true; // at least one header parameter
            nrheader++;
          } else {
            data.useBodyParameters = true; // at least one body parameter
            nrbody++;
          }
        }
        data.header_parameters_nrs = new int[nrheader];
        data.headerParameters = new NameValuePair[nrheader];
        data.body_parameters_nrs = new int[nrbody];
        data.bodyParameters = new NameValuePair[nrbody];
        int posHeader = 0;
        int posBody = 0;
        for (int i = 0; i < nrargs; i++) {
          int fieldIndex = data.inputRowMeta.indexOfValue(argumentFields.get(i).getName());
          if (fieldIndex < 0) {
            logError(
                BaseMessages.getString(PKG, PKG_ERROR_FINDING_FIELD)
                    + argumentFields.get(i).getName()
                    + "]");
            throw new HopTransformException(
                BaseMessages.getString(
                    PKG, "HTTPPOST.Exception.CouldnotFindField", argumentFields.get(i).getName()));
          }
          if (argumentFields.get(i).isHeader()) {
            data.header_parameters_nrs[posHeader] = fieldIndex;
            data.headerParameters[posHeader] =
                new BasicNameValuePair(
                    resolve(argumentFields.get(i).getParameter()),
                    data.outputRowMeta.getString(r, data.header_parameters_nrs[posHeader]));
            posHeader++;
            if (CONTENT_TYPE.equalsIgnoreCase(argumentFields.get(i).getParameter())) {
              data.contentTypeHeaderOverwrite = true; // Content-type will be overwritten
            }
          } else {
            data.body_parameters_nrs[posBody] = fieldIndex;
            data.bodyParameters[posBody] =
                new BasicNameValuePair(
                    resolve(argumentFields.get(i).getParameter()),
                    data.outputRowMeta.getString(r, data.body_parameters_nrs[posBody]));
            posBody++;
          }
        }
      }
      // set query parameters
      int nrQuery = queryFields.size();
      if (nrQuery > 0) {
        data.useQueryParameters = true;
        data.query_parameters_nrs = new int[nrQuery];
        data.queryParameters = new NameValuePair[nrQuery];
        for (int i = 0; i < nrQuery; i++) {
          data.query_parameters_nrs[i] =
              data.inputRowMeta.indexOfValue(queryFields.get(i).getName());
          if (data.query_parameters_nrs[i] < 0) {
            logError(
                BaseMessages.getString(PKG, PKG_ERROR_FINDING_FIELD)
                    + queryFields.get(i).getName()
                    + "]");
            throw new HopTransformException(
                BaseMessages.getString(
                    PKG, "HTTPPOST.Exception.CouldnotFindField", queryFields.get(i).getName()));
          }
          data.queryParameters[i] =
              new BasicNameValuePair(
                  resolve(queryFields.get(i).getParameter()),
                  data.outputRowMeta.getString(r, data.query_parameters_nrs[i]));
        }
      }
      // set request entity?
      if (!Utils.isEmpty(meta.getRequestEntity())) {
        data.indexOfRequestEntity =
            data.inputRowMeta.indexOfValue(resolve(meta.getRequestEntity()));
        if (data.indexOfRequestEntity < 0) {
          throw new HopTransformException(
              BaseMessages.getString(
                  PKG,
                  "HTTPPOST.Exception.CouldnotFindRequestEntityField",
                  meta.getRequestEntity()));
        }
      }
      data.realEncoding = resolve(meta.getEncoding());
      data.realContentType = resolve(meta.getContentType());
    } // end if first

    try {
      Object[] outputRowData = callHttpPOST(r);
      // copy row to output rowset(s)
      putRow(data.outputRowMeta, outputRowData);

      if (checkFeedback(getLinesRead()) && isDetailed()) {
        logDetailed(BaseMessages.getString(PKG, "HTTPPOST.LineNumber") + getLinesRead());
      }
    } catch (HopException e) {
      String errorMessage;

      // Whatever went wrong may quote the URL, or a header or body it was sent with. The error
      // row travels on to wherever the error hop leads, so it gets the same treatment as the log.
      if (getTransformMeta().isDoingErrorHandling()) {
        errorMessage = CredentialRedactor.redact(e.toString());
      } else {
        logError(
            BaseMessages.getString(PKG, "HTTPPOST.ErrorInTransformRunning")
                + CredentialRedactor.redact(e.getMessage()));
        setErrors(1);
        logError(CredentialRedactor.redact(Const.getStackTracker(e)));
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }

      // Simply add this row to the error row
      putError(getInputRowMeta(), r, 1, errorMessage, null, "HTTPPOST001");
    }

    return true;
  }

  @VisibleForTesting
  String getRequestBodyParamsAsStr(NameValuePair[] pairs, String charset) {
    if (pairs == null || pairs.length == 0) {
      return "";
    }

    Charset cs = Charset.forName(!StringUtil.isEmpty(charset) ? charset : Const.UTF_8);
    return URLEncodedUtils.format(Arrays.asList(pairs), cs);
  }

  @Override
  public boolean init() {
    final Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.http.url_from_field", meta.isUrlInField());
    attributes.put("hop.http.ignore_ssl", meta.isIgnoreSsl());
    attributes.put("hop.http.post_file", meta.isPostAFile());
    attributes.put("hop.http.multipart", meta.isMultipartupload());
    final String encoding = meta.getEncoding();
    if (encoding != null) {
      try {
        attributes.put("hop.http.encoding", Charset.forName(encoding).name());
      } catch (Exception e) {
        // omit unresolved encoding
      }
    }
    getExtensionDataMap().put(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY, attributes);
    if (super.init()) {
      // get authentication settings once
      data.realProxyHost = resolve(meta.getProxyHost());
      data.realProxyPort = Const.toInt(resolve(meta.getProxyPort()), 8080);
      data.realProxyUsername = resolve(meta.getProxyUsername());
      data.realProxyPassword = Utils.resolvePassword(variables, meta.getProxyPassword());
      data.realNonProxyHosts = resolve(meta.getNonProxyHosts());
      data.realHttpLogin = resolve(meta.getHttpLogin());
      data.realHttpPassword = Utils.resolvePassword(variables, meta.getHttpPassword());

      data.realSocketTimeout = Const.toInt(resolve(meta.getSocketTimeout()), -1);
      data.realConnectionTimeout = Const.toInt(resolve(meta.getConnectionTimeout()), -1);
      data.realcloseIdleConnectionsTime =
          Const.toInt(resolve(meta.getCloseIdleConnectionsTime()), -1);

      if (!loadRestConnection()) {
        return false;
      }

      // Resolved here rather than on the first row: the base URL it may hang off belongs to the
      // connection just loaded, and every request needs it, including the first.
      data.realUrl =
          data.restConnection == null
              ? resolve(meta.getUrl())
              : RestConnection.resolveAgainstBase(
                  resolve(data.restConnection.getBaseUrl()), resolve(meta.getUrl()));

      return true;
    }
    return false;
  }

  /**
   * Loads the selected REST connection and the client that goes with it. Returns false when a
   * connection is named but cannot be loaded, which has to stop the transform: falling back to the
   * transform's own fields would send the request somewhere else, unauthenticated.
   */
  private boolean loadRestConnection() {
    String realConnectionName = resolve(meta.getConnectionName());
    if (Utils.isEmpty(realConnectionName)) {
      return true;
    }
    try {
      data.restConnection =
          metadataProvider.getSerializer(RestConnection.class).load(realConnectionName);
      if (data.restConnection == null) {
        logError(
            BaseMessages.getString(PKG, "HTTPPOST.Error.ConnectionNotFound", realConnectionName));
        return false;
      }
      data.restConnection.setVariables(this);
      RestClientSettings settings = data.restConnection.createClientSettings();
      data.restAuthenticator = new RestAuthenticator(settings);
      data.restConnectionClient =
          RestClientFactory.createClient(settings, data.restAuthenticator, getLogChannel());
      return true;
    } catch (Exception e) {
      // Keep the cause: a class loader split between the metadata plugin and this transform
      // surfaces here as a ClassCastException, which is not a missing connection at all.
      logError(
          BaseMessages.getString(PKG, "HTTPPOST.Error.ConnectionNotLoaded", realConnectionName), e);
      return false;
    }
  }

  @Override
  public void dispose() {
    if (data.restConnectionClient != null) {
      try {
        data.restConnectionClient.close();
      } catch (IOException e) {
        logError(BaseMessages.getString(PKG, "HTTPPOST.Error.ClosingClient"), e);
      }
      data.restConnectionClient = null;
    }
    super.dispose();
  }

  /**
   * The client to execute with: the one built from the selected REST connection, or a client
   * configured from this transform's own fields.
   *
   * <p>Credentials are registered for the host they belong to rather than for any host at all: a
   * proxy asking for authentication of its own used to be answered with the web server's user name
   * and password, because a single wildcard {@link org.apache.hc.client5.http.auth.AuthScope}
   * matched both challenges (issue #3440).
   */
  private CloseableHttpClient httpClient(HttpHost target) {
    if (data.restConnectionClient != null) {
      return data.restConnectionClient;
    }
    HttpClientManager.HttpClientBuilderFacade clientBuilder =
        HttpClientManager.getInstance().createBuilder();

    if (data.realConnectionTimeout > -1) {
      clientBuilder.setConnectionTimeout(data.realConnectionTimeout);
    }
    if (data.realSocketTimeout > -1) {
      clientBuilder.setSocketTimeout(data.realSocketTimeout);
    }
    if (StringUtils.isNotBlank(data.realHttpLogin)) {
      clientBuilder.setCredentials(
          data.realHttpLogin, data.realHttpPassword, new AuthScope(target));
    }
    if (StringUtils.isNotBlank(data.realProxyHost)) {
      HttpHost proxy = new HttpHost("http", data.realProxyHost, data.realProxyPort);
      clientBuilder.setProxy(proxy.getHostName(), proxy.getPort(), proxy.getSchemeName());
      clientBuilder.setNonProxyHosts(data.realNonProxyHosts);
      if (StringUtils.isNotBlank(data.realProxyUsername)) {
        clientBuilder.setCredentials(
            data.realProxyUsername, data.realProxyPassword, new AuthScope(proxy));
      }
    }
    if (meta.isIgnoreSsl()) {
      clientBuilder.ignoreSsl(true);
    }
    return clientBuilder.build();
  }

  /**
   * Bearer, API-key and preemptive Basic authentication are request headers rather than answers to
   * a challenge, so the connection writes them onto every request itself. They stay scoped to the
   * connection's base URL: an absolute URL on another host is sent without them. The connection's
   * static headers follow the same rule, but a header this transform already set wins.
   */
  private void addConnectionAuthentication(
      org.apache.hc.client5.http.classic.methods.HttpPost post, URI uri) {
    if (data.restAuthenticator != null) {
      data.restAuthenticator.applyTo(post, uri.toString());
    }
  }

  /**
   * add http headers
   *
   * @param post the HTTP POST request to which the multipart entity will be attached
   */
  private void addHttpHeaders(
      org.apache.hc.client5.http.classic.methods.HttpPost post, Object[] rowData)
      throws HopValueException {
    // add HttpPost header ContentType
    addHeadersContentType(post);

    // HEADER PARAMETERS
    if (data.useHeaderParameters) {
      // set header parameters that we want to send
      for (int i = 0; i < data.header_parameters_nrs.length; i++) {
        post.addHeader(
            data.headerParameters[i].getName(),
            data.inputRowMeta.getString(rowData, data.header_parameters_nrs[i]));

        if (isDebug()) {
          logDebug(
              BaseMessages.getString(
                  PKG,
                  PKG_HEADER_VALUE,
                  data.headerParameters[i].getName(),
                  CredentialRedactor.redactValue(
                      data.headerParameters[i].getName(),
                      data.inputRowMeta.getString(rowData, data.header_parameters_nrs[i]))));
        }
      }
    }
  }

  /**
   * add HttpPost header ContentType, when one is configured on the transform. The default, {@code
   * text/xml}, is added later by {@link #addDefaultContentType}.
   *
   * @param post the HTTP POST request to which the multipart entity will be attached
   */
  private void addHeadersContentType(org.apache.hc.client5.http.classic.methods.HttpPost post) {
    if (!data.contentTypeHeaderOverwrite && !meta.isPostAFile() && !isDefaultContentType()) {
      setContentType(post, data.realContentType);
    }
  }

  /**
   * The default content type, {@code text/xml}, for a request that has none yet. It comes after the
   * connection's static headers: a static {@code Content-Type} on the REST connection wins over
   * this default, but not over a content type configured on the transform (issue #9551).
   */
  private void addDefaultContentType(org.apache.hc.client5.http.classic.methods.HttpPost post) {
    if (!data.contentTypeHeaderOverwrite
        && !meta.isPostAFile()
        && isDefaultContentType()
        && !post.containsHeader(CONTENT_TYPE)) {
      setContentType(post, CONTENT_TYPE_TEXT_XML);
    }
  }

  /**
   * Whether the content type is the default rather than one picked on the transform: empty (older
   * pipelines, from before the content type became configurable) or {@code text/xml}, which is what
   * a new transform starts with.
   */
  private boolean isDefaultContentType() {
    return Utils.isEmpty(data.realContentType)
        || CONTENT_TYPE_TEXT_XML.equalsIgnoreCase(data.realContentType.trim());
  }

  private void setContentType(
      org.apache.hc.client5.http.classic.methods.HttpPost post, String contentType) {
    // Specify content type and encoding
    // If content encoding is not explicitly specified
    // ISO-8859-1 is assumed by the POSTMethod
    String headerValue =
        Utils.isEmpty(data.realEncoding) ? contentType : contentType + "; " + data.realEncoding;
    post.setHeader(CONTENT_TYPE, headerValue);
    if (isDebug()) {
      logDebug(BaseMessages.getString(PKG, PKG_HEADER_VALUE, CONTENT_TYPE, headerValue));
    }
  }

  /**
   * add http query params
   *
   * @param post the HTTP POST request to which the multipart entity will be attached
   * @param rowData row data
   */
  private void addQueryParams(
      org.apache.hc.client5.http.classic.methods.HttpPost post, Object[] rowData)
      throws HopValueException, UnsupportedEncodingException {
    if (!data.useQueryParameters) {
      return;
    }

    // QUERY PARAMETERS
    for (int i = 0; i < data.query_parameters_nrs.length; i++) {
      String name = data.queryParameters[i].getName();
      String value = data.inputRowMeta.getString(rowData, data.query_parameters_nrs[i]);
      data.queryParameters[i] = new BasicNameValuePair(name, value);

      if (isDebug()) {
        logDebug(
            BaseMessages.getString(
                PKG, "HTTPPOST.Log.QueryValue", name, CredentialRedactor.redactValue(name, value)));
      }
    }

    post.setEntity(new UrlEncodedFormEntity(Arrays.asList(data.queryParameters)));
  }

  /**
   * set body parameters that we want to send
   *
   * @param post the HTTP POST request to which the multipart entity will be attached
   * @param rowData row data
   */
  private void addBodyParams(
      org.apache.hc.client5.http.classic.methods.HttpPost post,
      Object[] rowData,
      MultipartEntityBuilder multipart)
      throws HopException {
    if (!data.useBodyParameters) {
      return;
    }

    // set body parameters that we want to send
    for (int i = 0; i < data.body_parameters_nrs.length; i++) {
      String name = data.bodyParameters[i].getName();
      String value = data.inputRowMeta.getString(rowData, data.body_parameters_nrs[i]);

      if (multipart != null) {
        multipart.addTextBody(
            name,
            value,
            ContentType.TEXT_PLAIN.withCharset(
                !StringUtil.isEmpty(data.realEncoding) ? data.realEncoding : Const.UTF_8));
      } else {
        data.bodyParameters[i] = new BasicNameValuePair(name, value);
      }

      if (isDebug()) {
        logDebug(
            BaseMessages.getString(
                PKG, "HTTPPOST.Log.BodyValue", name, CredentialRedactor.redactValue(name, value)));
      }
    }

    //
    if (multipart == null) {
      String bodyParams = getRequestBodyParamsAsStr(data.bodyParameters, data.realEncoding);
      post.setEntity((new StringEntity(bodyParams, ContentType.TEXT_XML.withCharset("US-ASCII"))));
    }
  }

  /**
   * add file params
   *
   * @param rowData row data
   */
  private void addBodyFileParam(
      org.apache.hc.client5.http.classic.methods.HttpPost post,
      Object[] rowData,
      MultipartEntityBuilder multipart)
      throws UnsupportedEncodingException, HopFileException, HopValueException {
    if (data.indexOfRequestEntity < 0) {
      return;
    }

    // Set request entity?
    String tmp = data.inputRowMeta.getString(rowData, data.indexOfRequestEntity);
    byte[] bytes;
    // Request content will be retrieved directly
    // from the input stream
    // Per default, the request content needs to be buffered
    // in order to determine its length.
    // Request body buffering can be avoided when
    // content length is explicitly specified

    if (meta.isPostAFile()) {
      if (!tmp.isEmpty()) {
        multipart.addBinaryBody("file", HopVfs.getFileObject(resolve(tmp)).getPath().toFile());
      }
      return;
    }

    if ((data.realEncoding != null) && (!data.realEncoding.isEmpty())) {
      bytes = tmp.getBytes(data.realEncoding);
    } else {
      bytes = tmp.getBytes();
    }

    if (meta.isMultipartupload()) {
      multipart.addBinaryBody("file", bytes);
      return;
    }

    attachRawRequestEntityIfNeeded(post, bytes);
  }

  @VisibleForTesting
  void attachRawRequestEntityIfNeeded(
      org.apache.hc.client5.http.classic.methods.HttpPost post, byte[] bytes) {
    // In the non-multipart case the request entity field is the raw POST body when no other body
    // has been configured.
    if (post.getEntity() == null) {
      post.setEntity(new ByteArrayEntity(bytes, ContentType.APPLICATION_OCTET_STREAM));
    }
  }

  @VisibleForTesting
  Long getTrackedDataVolumeOut() {
    return dataVolumeOut;
  }

  /**
   * Attach body parameters to the HTTP POST request after all parts have been prepared.
   *
   * @param post the HTTP POST request to which the multipart entity will be attached
   * @param multipart if {@code null}, no entity will be set on the request
   */
  private void addBodyParamsAfter(
      org.apache.hc.client5.http.classic.methods.HttpPost post, MultipartEntityBuilder multipart) {
    if (multipart != null) {
      post.setEntity(multipart.build());
    }
  }
}
