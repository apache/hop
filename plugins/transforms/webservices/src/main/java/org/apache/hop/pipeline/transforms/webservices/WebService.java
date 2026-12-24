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

package org.apache.hop.pipeline.transforms.webservices;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.DecimalFormat;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.auth.AuthCache;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.classic.HttpClient;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.auth.BasicAuthCache;
import org.apache.hc.client5.http.impl.auth.BasicScheme;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.HttpClientManager;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.core.xml.XmlParserFactoryProducer;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageHttpIoEmitter;
import org.apache.hop.lineage.LineageSinkRoutes;
import org.apache.hop.lineage.model.HttpDirection;
import org.apache.hop.lineage.model.HttpLineagePayload;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.webservices.wsdl.Wsdl;
import org.apache.hop.pipeline.transforms.webservices.wsdl.WsdlOpParameter;
import org.apache.hop.pipeline.transforms.webservices.wsdl.WsdlOpParameterList;
import org.apache.hop.pipeline.transforms.webservices.wsdl.WsdlOperation;
import org.apache.hop.pipeline.transforms.webservices.wsdl.XsdType;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

public class WebService extends BaseTransform<WebServiceMeta, WebServiceData> {
  private static final Class<?> PKG = WebServiceMeta.class;

  public static final String NS_PREFIX = "ns";
  public static final String CONST_V_READER_GET_LOCAL_NAME = "vReader.getLocalName = ";
  public static final String CONST_OUT_FIELD_ARGUMENT_NAME = "OutFieldArgumentName = ";

  private int nbRowProcess;

  private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");

  private final SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd");

  private final SimpleDateFormat dateTimeFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss");

  private final DecimalFormat decFormat = new DecimalFormat("00");

  private Date dateRef;

  private Wsdl cachedWsdl;

  private HttpClientContext cachedHostConfiguration;

  private HttpClient cachedHttpClient;

  private String cachedURLService;

  private WsdlOperation cachedOperation;

  private WebServiceMeta cachedMeta;

  public WebService(
      TransformMeta aTransformMeta,
      WebServiceMeta meta,
      WebServiceData data,
      int value,
      PipelineMeta aPipelineMeta,
      Pipeline aPipeline) {
    super(aTransformMeta, meta, data, value, aPipelineMeta, aPipeline);

    // Reference date used to format hours
    try {
      dateRef = timeFormat.parse("00:00:00");
    } catch (ParseException e) {
      logError("Unexpected error in WebService constructor: ", e);
      setErrors(1);
      stopAll();
    }
  }

  @Override
  public boolean processRow() throws HopException {
    // if a URL is not specified, throw an exception
    if (Utils.isEmpty(meta.getUrl())) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0014.urlNotSpecified", getTransformName()));
    }

    // if an operation is not specified, throw an exception
    if (Utils.isEmpty(meta.getOperationName())) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "WebServices.ERROR0015.OperationNotSelected", getTransformName()));
    }

    Object[] vCurrentRow = getRow();

    if (first) {
      first = false;

      if (getInputRowMeta() != null) {
        data.outputRowMeta = getInputRowMeta().clone();
      } else {
        data.outputRowMeta = new RowMeta();
      }
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      defineIndexList(getInputRowMeta(), vCurrentRow);
    } else {
      // Input from previous transforms, no longer getting any rows, call it a day...
      //
      if (vCurrentRow == null) {
        setOutputDone();
        return false;
      }
    }

    if (vCurrentRow != null) {
      nbRowProcess++;
      data.argumentRows.add(vCurrentRow);
    }

    if ((vCurrentRow == null && (nbRowProcess % meta.getCallTransform() != 0))
        || (vCurrentRow != null
            && (nbRowProcess > 0 && nbRowProcess % meta.getCallTransform() == 0))
        || (vCurrentRow == null && (!meta.hasFieldsIn()))) {
      requestSOAP(vCurrentRow, getInputRowMeta());
    }

    // No input received, this one lookup execution is all we're going to do.
    //
    if (vCurrentRow == null) {
      setOutputDone();
    }
    return vCurrentRow != null;
  }

  private List<Integer> indexList;

  private void defineIndexList(IRowMeta rowMeta, Object[] vCurrentRow) throws HopException {
    // Create an index list for the input fields
    //
    indexList = new ArrayList<>();
    if (rowMeta != null) {
      for (WebServiceField curField : meta.getFieldsIn()) {
        int index = rowMeta.indexOfValue(curField.getName());
        if (index >= 0) {
          indexList.add(index);
        } else {
          throw new HopException(
              "Required input field ["
                  + curField.getName()
                  + "] couldn't be found in the transform input");
        }
      }
    }

    // Create a map for the output values too
    //
    for (WebServiceField curField : meta.getFieldsOut()) {
      int index = data.outputRowMeta.indexOfValue(curField.getName());
      if (index >= 0) {
        // Keep a mapping between the web service name and the index of the target field.
        // This makes it easier to populate the fields later on, reading back the result.
        //
        data.indexMap.put(curField.getWsName(), index);
      }
    }
  }

  private String getRequestXML(WsdlOperation operation, boolean qualifyWSField)
      throws HopException {
    WsdlOpParameterList parameters = operation.getParameters();
    String requestOperation = Const.NVL(meta.getOperationRequestName(), meta.getOperationName());
    Iterator<WsdlOpParameter> iterator = parameters.iterator();

    List<String> bodyNames = new ArrayList<>();

    while (iterator.hasNext()) {
      WsdlOpParameter wsdlOpParameter = iterator.next();
      bodyNames.add(wsdlOpParameter.getName().getLocalPart());
    }

    List<String> headerNames = new ArrayList<>(parameters.getHeaderNames());

    StringBuilder xml = new StringBuilder();

    // TODO We only manage one name variables for all the elements. See in the
    // future how to manage multiple name spaces
    //
    xml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    xml.append(
        "<soapenv:Envelope xmlns:soapenv=\"http://schemas.xmlsoap.org/soap/envelope/\" "
            + "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xmlns:"
            + NS_PREFIX
            + "=\"");
    xml.append(meta.getOperationNamespace());
    xml.append("\">\n");

    xml.append("  <soapenv:Header>\n");
    addParametersToXML(xml, headerNames, qualifyWSField);
    xml.append("  </soapenv:Header>\n");

    xml.append("  <soapenv:Body>\n");

    xml.append("    <" + NS_PREFIX + ":")
        .append(requestOperation)
        .append(">\n"); // OPEN request operation
    if (!Utils.isEmpty(meta.getInFieldContainerName())) {
      xml.append("      <" + NS_PREFIX + ":" + meta.getInFieldContainerName() + ">\n");
    }

    addParametersToXML(xml, bodyNames, qualifyWSField);

    if (!Utils.isEmpty(meta.getInFieldContainerName())) {
      xml.append("      </" + NS_PREFIX + ":" + meta.getInFieldContainerName() + ">\n");
    }
    xml.append("    </" + NS_PREFIX + ":")
        .append(requestOperation)
        .append(">\n"); // CLOSE request operation
    xml.append("  </soapenv:Body>\n");
    xml.append("</soapenv:Envelope>\n");

    return xml.toString();
  }

  /**
   * @param xml the XML this method is appending to.
   * @param names the header names
   * @param qualifyWSField indicates if the we are to use the namespace prefix when writing the WS
   *     field name
   * @throws HopException
   */
  private void addParametersToXML(StringBuilder xml, List<String> names, boolean qualifyWSField)
      throws HopException {

    // Add the row parameters...
    //
    for (Object[] vCurrentRow : data.argumentRows) {

      if (!Utils.isEmpty(meta.getInFieldArgumentName())) {
        xml.append("        <")
            .append(NS_PREFIX)
            .append(":")
            .append(meta.getInFieldArgumentName())
            .append(">\n");
      }

      for (Integer index : indexList) {
        IValueMeta vCurrentValue = getInputRowMeta().getValueMeta(index);
        Object data = vCurrentRow[index];

        WebServiceField field = meta.getFieldInFromName(vCurrentValue.getName());
        if (field != null && names.contains(field.getWsName())) {
          if (!vCurrentValue.isNull(data)) {
            xml.append("          <");
            if (qualifyWSField) {
              xml.append(NS_PREFIX).append(":");
            }
            xml.append(field.getWsName()).append(">");

            if (XsdType.TIME.equals(field.getXsdType())) {
              // Allow to deal with hours like 36:12:12 (> 24h)
              long millis = vCurrentValue.getDate(data).getTime() - dateRef.getTime();
              xml.append(decFormat.format(millis / 3600000))
                  .append(":")
                  .append(decFormat.format((millis % 3600000) / 60000))
                  .append(":")
                  .append(decFormat.format(((millis % 60000) / 1000)));
            } else if (XsdType.DATE.equals(field.getXsdType())) {
              xml.append(dateFormat.format(vCurrentValue.getDate(data)));
            } else if (XsdType.BOOLEAN.equals(field.getXsdType())) {
              xml.append(Boolean.TRUE.equals(vCurrentValue.getBoolean(data)) ? "true" : "false");
            } else if (XsdType.DATE_TIME.equals(field.getXsdType())) {
              xml.append(dateTimeFormat.format(vCurrentValue.getDate(data)));
            } else if (vCurrentValue.isNumber()) {
              // TODO: To Fix !! This is very bad coding...
              //
              xml.append(vCurrentValue.getString(data).trim().replace(',', '.'));
            } else {
              xml.append(Const.trim(vCurrentValue.getString(data)));
            }

            xml.append("</");
            if (qualifyWSField) {
              xml.append(NS_PREFIX).append(":");
            }
            xml.append(field.getWsName()).append(">\n");

          } else {
            xml.append("          <")
                .append(NS_PREFIX)
                .append(":")
                .append(field.getWsName())
                .append(" xsi:nil=\"true\"/>\n");
          }
        }
      }
      if (!Utils.isEmpty(meta.getInFieldArgumentName())) {
        xml.append("        </")
            .append(NS_PREFIX)
            .append(":")
            .append(meta.getInFieldArgumentName())
            .append(">\n");
      }
    }
  }

  private synchronized void requestSOAP(Object[] rowData, IRowMeta rowMeta) throws HopException {
    initWsdlEnv();
    HttpPost vHttpMethod = null;
    HttpEntity httpEntity = null;
    Charset charSet = Charset.defaultCharset();
    final var lineageEnabled = LineageSinkRoutes.isEnabled(this);
    long httpLineageStart = lineageEnabled ? System.currentTimeMillis() : 0L;
    Integer httpLineageStatus = null;
    String httpLineageUrl = null;
    Long httpLineageReqBytes = null;
    Long httpLineageRespBytes = null;
    boolean httpLineageOk = false;
    String httpLineageErr = null;
    try {
      String xml =
          getRequestXML(
              cachedOperation,
              cachedWsdl.getWsdlTypes().isElementFormQualified(cachedWsdl.getTargetNamespace()));

      if (lineageEnabled) {
        httpLineageReqBytes = (long) xml.getBytes(StandardCharsets.UTF_8).length;
      }

      if (isDetailed()) {
        logDetailed(BaseMessages.getString(PKG, "WebServices.Log.SOAPEnvelope"));
        logDetailed(xml);
      }

      vHttpMethod = getHttpMethod(cachedURLService);
      if (lineageEnabled) {
        if (lineageEnabled) {
          httpLineageUrl = vHttpMethod.getUri().toString();
        }
      }

      HttpEntity requestEntity =
          new ByteArrayEntity(xml.getBytes(StandardCharsets.UTF_8), ContentType.TEXT_XML);
      vHttpMethod.setEntity(requestEntity);
      org.apache.hc.core5.http.ClassicHttpResponse httpResponse =
          (org.apache.hc.core5.http.ClassicHttpResponse)
              cachedHttpClient.execute(vHttpMethod, cachedHostConfiguration);
      int responseCode = httpResponse.getCode();
      if (responseCode == HttpStatus.SC_MOVED_PERMANENTLY) {
        String newLocation = getLocationFrom(vHttpMethod);
        vHttpMethod = getHttpMethod(newLocation);
        vHttpMethod.setEntity(requestEntity);
        httpResponse =
            (org.apache.hc.core5.http.ClassicHttpResponse)
                cachedHttpClient.execute(vHttpMethod, cachedHostConfiguration);
        responseCode = httpResponse.getCode();
        httpLineageUrl = vHttpMethod.getUri().toString();
      }
      httpLineageStatus = responseCode;
      if (responseCode == HttpStatus.SC_OK) {
        httpEntity = httpResponse.getEntity();
        charSet = StandardCharsets.UTF_8;
        if (httpEntity != null) {
          long cl = httpEntity.getContentLength();
          if (cl >= 0) {
            httpLineageRespBytes = cl;
          }
        }
        processRows(
            httpEntity.getContent(),
            rowData,
            rowMeta,
            cachedWsdl.getWsdlTypes().isElementFormQualified(cachedWsdl.getTargetNamespace()),
            charSet.toString());
        httpLineageOk = true;
      } else if (responseCode == HttpStatus.SC_UNAUTHORIZED) {
        throw new HopTransformException(
            BaseMessages.getString(PKG, "WebServices.ERROR0011.Authentication", cachedURLService));
      } else if (responseCode == HttpStatus.SC_NOT_FOUND) {
        throw new HopTransformException(
            BaseMessages.getString(PKG, "WebServices.ERROR0012.NotFound", cachedURLService));
      } else if (responseCode == HttpStatus.SC_INTERNAL_SERVER_ERROR) {
        throw new HopTransformException("Internal Server Error 500: " + cachedURLService);
      } else {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG,
                "WebServices.ERROR0001.ServerError",
                Integer.toString(responseCode),
                Const.NVL(readEntity(httpResponse.getEntity(), charSet.toString()), ""),
                cachedURLService));
      }
    } catch (UnknownHostException e) {
      httpLineageErr = e.getMessage();
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0013.UnknownHost", cachedURLService), e);
    } catch (IOException e) {
      httpLineageErr = e.getMessage();
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0005.IOException", cachedURLService), e);
    } catch (URISyntaxException e) {
      httpLineageErr = e.getMessage();
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0002.InvalidURI", cachedURLService), e);
    } finally {
      try {
        if (lineageEnabled) {
          LineageHttpIoEmitter.emitTransformHttpIo(
              this,
              new HttpLineagePayload(
                  HttpDirection.CLIENT,
                  "POST",
                  httpLineageUrl != null ? httpLineageUrl : cachedURLService,
                  httpLineageStatus,
                  httpLineageReqBytes != null && httpLineageReqBytes > 0
                      ? httpLineageReqBytes
                      : null,
                  httpLineageRespBytes != null && httpLineageRespBytes > 0
                      ? httpLineageRespBytes
                      : null,
                  System.currentTimeMillis() - httpLineageStart,
                  httpLineageOk,
                  httpLineageErr));
        }
      } catch (Exception ignored) {
        // optional lineage
      }
      data.argumentRows.clear(); // ready for the next batch.
    }
  }

  private void initWsdlEnv() throws HopException {
    if (meta.equals(cachedMeta)) {
      return;
    }
    cachedMeta = meta;

    try {
      cachedWsdl =
          new Wsdl(
              data.realUrl,
              this,
              null,
              null,
              resolve(meta.getHttpLogin()),
              Encr.decryptPasswordOptionallyEncrypted(resolve(meta.getHttpPassword())));
    } catch (Exception e) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0013.ExceptionLoadingWSDL"), e);
    }

    cachedURLService = cachedWsdl.getServiceEndpoint();
    cachedHostConfiguration = HttpClientContext.create();
    cachedHttpClient = getHttpClient(cachedHostConfiguration, cachedURLService);
    // Generate the XML to send over, determine the correct name for the request...
    //
    cachedOperation = cachedWsdl.getOperation(meta.getOperationName());
    if (cachedOperation == null) {
      throw new HopException(
          BaseMessages.getString(
              PKG,
              "WebServices.Exception.OperarationNotSupported",
              meta.getOperationName(),
              meta.getUrl()));
    }
  }

  static String getLocationFrom(HttpPost method) {
    Header locationHeader = method.getFirstHeader("Location");
    return locationHeader.getValue();
  }

  HttpPost getHttpMethod(String vURLService) throws URISyntaxException {
    URIBuilder uriBuilder = new URIBuilder(vURLService);
    HttpPost vHttpMethod = new HttpPost(uriBuilder.build());

    vHttpMethod.setHeader("Content-Type", "text/xml;charset=UTF-8");

    String soapAction = "\"" + meta.getOperationNamespace();
    if (!meta.getOperationNamespace().endsWith("/")) {
      soapAction += "/";
    }
    soapAction += meta.getOperationName() + "\"";
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(PKG, "WebServices.Log.UsingRequestHeaderSOAPAction", soapAction));
    }
    vHttpMethod.setHeader("SOAPAction", soapAction);

    return vHttpMethod;
  }

  private HttpClient getHttpClient(HttpClientContext context, String serviceUrl) {
    HttpClientManager.HttpClientBuilderFacade clientBuilder =
        HttpClientManager.getInstance().createBuilder();

    String login = resolve(meta.getHttpLogin());
    String password = Encr.decryptPasswordOptionallyEncrypted(resolve(meta.getHttpPassword()));
    if (StringUtils.isNotBlank(login)) {
      clientBuilder.setCredentials(login, password);
    }
    if (StringUtils.isNotBlank(meta.getProxyHost())) {
      int proxyPort = Const.toInt(resolve(meta.getProxyPort()), 8080);
      clientBuilder.setProxy(meta.getProxyHost(), proxyPort);
    }
    CloseableHttpClient httpClient = clientBuilder.build();

    if (StringUtils.isNotBlank(login)) {
      HttpHost target = HttpClientManager.createHttpHost(URI.create(serviceUrl));
      AuthCache authCache = new BasicAuthCache();
      BasicScheme basicAuth = new BasicScheme();
      char[] passwordChars = password != null ? password.toCharArray() : new char[0];
      basicAuth.initPreemptive(new UsernamePasswordCredentials(login, passwordChars));
      authCache.put(target, basicAuth);
      context.setAuthCache(authCache);
    }

    return httpClient;
  }

  private static String readEntity(HttpEntity entity, String charset) throws IOException {
    try {
      return EntityUtils.toString(entity, charset);
    } catch (org.apache.hc.core5.http.ParseException e) {
      throw new IOException("Unable to parse SOAP response body", e);
    }
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.webservice_lookup.configured_input_field_count",
                (long) (meta.getFieldsIn() == null ? 0 : meta.getFieldsIn().size()),
                "hop.webservice_lookup.configured_output_field_count",
                (long) (meta.getFieldsOut() == null ? 0 : meta.getFieldsOut().size()),
                "hop.webservice_lookup.rows_per_call",
                (long) meta.getCallTransform(),
                "hop.webservice_lookup.return_reply_as_string",
                meta.isReturningReplyAsString()));

    data.indexMap = new Hashtable<>();
    data.realUrl = resolve(meta.getUrl());

    return super.init();
  }

  @Override
  public void dispose() {

    super.dispose();
  }

  private String readStringFromInputStream(InputStream is, String encoding)
      throws HopTransformException {

    try {

      StringBuilder sb = new StringBuilder(Math.max(16, is.available()));
      char[] tmp = new char[4096];

      try {
        Charset charset = encoding != null ? Charset.forName(encoding) : StandardCharsets.UTF_8;
        InputStreamReader reader = new InputStreamReader(is, charset);
        for (int cnt; (cnt = reader.read(tmp)) > 0; ) {
          sb.append(tmp, 0, cnt);
        }
      } finally {
        is.close();
      }
      return sb.toString();

    } catch (Exception e) {
      throw new HopTransformException(
          "Unable to read web service response data from input stream", e);
    }
  }

  void processRows(
      InputStream anXml,
      Object[] rowData,
      IRowMeta rowMeta,
      boolean ignoreNamespacePrefix,
      String encoding)
      throws HopException {
    // Just to make sure the old pipelines keep working...
    //
    if (meta.isCompatible()) {
      compatibleProcessRows(anXml, rowData, rowMeta, ignoreNamespacePrefix, encoding);
      return;
    }

    // First we should get the complete string
    // The problem is that the string can contain XML or any other format such as HTML saying the
    // service is no longer
    // available.
    // We're talking about a WEB service here.
    // As such, to keep the original parsing scheme, we first read the content.
    // Then we create an input stream from the content again.
    // It's elaborate, but that way we can report on the failure more correctly.
    //
    String response = readStringFromInputStream(anXml, encoding);

    try {

      // What is the expected response object for the operation?
      //
      DocumentBuilderFactory documentBuilderFactory =
          XmlParserFactoryProducer.createSecureDocBuilderFactory();
      documentBuilderFactory.setNamespaceAware(true);
      // Overwrite security feature
      documentBuilderFactory.setFeature(
          "http://apache.org/xml/features/disallow-doctype-decl", false);

      DocumentBuilder documentBuilder = documentBuilderFactory.newDocumentBuilder();

      Document doc = documentBuilder.parse(new InputSource(new StringReader(response)));

      Node envelopeNode = doc.getFirstChild();
      String nsPrefix = envelopeNode.getPrefix();
      Node bodyNode = XmlHandler.getSubNode(envelopeNode, nsPrefix + ":Body");
      if (bodyNode == null) {
        XmlHandler.getSubNode(envelopeNode, nsPrefix + ":body"); // retry, just in case!
      }

      // Create a few objects to help do the layout of XML snippets we find along the way
      //
      Transformer transformer = null;
      /*
       * as of BACKLOG-4068, explicit xalan factory references have been deprecated; we use the javax.xml factory
       * and let java's SPI determine the proper transformer implementation. In addition, tests has been made to
       * safeguard that existing code continues working as intended
       */

      TransformerFactory transformerFactory = XmlHandler.createSecureTransformerFactory();
      transformer = transformerFactory.newTransformer();

      transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "yes");
      transformer.setOutputProperty(OutputKeys.INDENT, "yes");

      if (isDetailed()) {
        StringWriter bodyXML = new StringWriter();
        transformer.transform(new DOMSource(bodyNode), new StreamResult(bodyXML));

        logDetailed(bodyXML.toString());
      }

      // The node directly below the body is the response node
      // It's apparently a hassle to get the name in a consistent way, but we know it's the first
      // element node
      //
      Node responseNode = null;
      NodeList nodeList = null;
      if (!Utils.isEmpty(meta.getRepeatingElementName())) {

        // We have specified the repeating element name : use it
        //
        nodeList = ((Element) bodyNode).getElementsByTagName(meta.getRepeatingElementName());

      } else {

        if (meta.isReturningReplyAsString()) {

          // Just return the complete reply as an XML string...
          //
          putWholeReplyRow(rowData, response);

        } else {

          // We just grab the list of nodes from the children of the body
          // Look for the first element node (first real child) and take that one.
          // For that child-element, we consider all the children below
          //
          NodeList responseChildren = bodyNode.getChildNodes();
          for (int i = 0; i < responseChildren.getLength(); i++) {
            Node responseChild = responseChildren.item(i);
            if (responseChild.getNodeType() == Node.ELEMENT_NODE) {
              responseNode = responseChild;
              break;
            }
          }

          // See if we want the whole block returned as XML...
          //
          if (meta.getFieldsOut().size() == 1) {
            WebServiceField field = meta.getFieldsOut().get(0);
            if (field.getWsName().equals(responseNode.getNodeName())) {
              // Pass the data as XML
              //
              StringWriter nodeXML = new StringWriter();
              transformer.transform(new DOMSource(responseNode), new StreamResult(nodeXML));
              putWholeReplyRow(rowData, nodeXML.toString());

            } else {
              if (responseNode != null) {
                nodeList = responseNode.getChildNodes();
              }
            }

          } else {
            if (responseNode != null) {
              nodeList = responseNode.getChildNodes();
            }
          }
        }
      }

      // The section below is just for repeating nodes. If we don't have those it ends here.
      //
      if (nodeList == null || meta.isReturningReplyAsString()) {
        return;
      }

      // Allocate a result row in case we are dealing with a single result row
      //
      Object[] outputRowData = createNewRow(rowData);

      // Now loop over the node list found above...
      //
      boolean singleRow = false;
      int fieldsFound = 0;
      for (int i = 0; i < nodeList.getLength(); i++) {
        Node node = nodeList.item(i);

        // This node either contains the data for a single row or it contains the first element of
        // a single result
        // response
        // If we find the node name in out output result fields list, we are going to consider it
        // a single row result.
        //
        WebServiceField field =
            meta.getFieldOutFromWsName(node.getNodeName(), ignoreNamespacePrefix);
        if (field != null) {
          if (getNodeValue(outputRowData, node, field, transformer, true)) {
            // We found a match.
            // This means that we are dealing with a single row
            // It also means that we need to update the output index pointer
            //
            singleRow = true;
            fieldsFound++;
          }
        } else {
          // If we didn't already get data in the previous block we'll assume multiple rows coming
          // back.
          //
          if (!singleRow) {
            // Sticking with the multiple-results scenario...
            //

            // TODO: remove next 2 lines, added for debug reasons.
            //
            if (isDetailed()) {
              StringWriter nodeXML = new StringWriter();
              transformer.transform(new DOMSource(node), new StreamResult(nodeXML));
              logDetailed(
                  BaseMessages.getString(
                      PKG, "WebServices.Log.ResultRowDataFound", nodeXML.toString()));
            }

            // Allocate a new row...
            //
            outputRowData = createNewRow(rowData);

            // Let's see what's in there...
            //
            NodeList childNodes = node.getChildNodes();
            for (int j = 0; j < childNodes.getLength(); j++) {
              Node childNode = childNodes.item(j);

              field = meta.getFieldOutFromWsName(childNode.getNodeName(), ignoreNamespacePrefix);
              if (field != null
                  && getNodeValue(outputRowData, childNode, field, transformer, false)) {
                // We found a match.
                // This means that we are dealing with a single row
                // It also means that we need to update the output index pointer
                //
                fieldsFound++;
              }
            }

            // Prevent empty rows from being sent out.
            //
            if (fieldsFound > 0) {
              // Send a row in a series of rows on its way.
              //
              putRow(data.outputRowMeta, outputRowData);
            }
          }
        }
      }

      if (singleRow && fieldsFound > 0) {
        // Send the single row on its way.
        //
        putRow(data.outputRowMeta, outputRowData);
      }
    } catch (Exception e) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0010.OutputParsingError", response), e);
    }
  }

  /**
   * Allocate an output row. It starts with the input fields only when we pass those along:
   * otherwise the input values would end up in the output fields the reply doesn't fill.
   */
  private Object[] createNewRow(Object[] inputRowData) {
    return inputRowData == null || !meta.isPassingInputData()
        ? RowDataUtil.allocateRowData(data.outputRowMeta.size())
        : RowDataUtil.createResizedCopy(inputRowData, data.outputRowMeta.size());
  }

  /**
   * Send a row with a complete piece of the reply, as XML, in the first output field. The output
   * fields come after the input fields when those are passed along, and first otherwise.
   */
  private void putWholeReplyRow(Object[] rowData, String xml) throws HopTransformException {
    Object[] outputRowData = createNewRow(rowData);
    int index = data.outputRowMeta.size() - meta.getFieldsOut().size();
    if (index < data.outputRowMeta.size()) {
      outputRowData[index] = xml;
    }
    putRow(data.outputRowMeta, outputRowData);
  }

  private void compatibleProcessRows(
      InputStream anXml,
      Object[] rowData,
      IRowMeta rowMeta,
      boolean ignoreNamespacePrefix,
      String encoding)
      throws HopException {

    // First we should get the complete string
    // The problem is that the string can contain XML or any other format such as HTML saying the
    // service is no longer
    // available.
    // We're talking about a WEB service here.
    // As such, to keep the original parsing scheme, we first read the content.
    // Then we create an input stream from the content again.
    // It's elaborate, but that way we can report on the failure more correctly.
    //
    String response = readStringFromInputStream(anXml, encoding);

    // Create a new reader to feed into the XML Input Factory below...
    //
    StringReader stringReader = new StringReader(response);

    // TODO Very empirical : see if we can do something better here
    try {
      XMLInputFactory vFactory = XmlParserFactoryProducer.createSecureXmlInputFactory();
      XMLStreamReader vReader = vFactory.createXMLStreamReader(stringReader);

      Object[] outputRowData = RowDataUtil.allocateRowData(data.outputRowMeta.size());
      int outputIndex = 0;

      boolean processing = false;
      boolean oneValueRowProcessing = false;
      for (int event = vReader.next(); vReader.hasNext(); event = vReader.next()) {
        switch (event) {
          case XMLStreamConstants.START_ELEMENT:

            // Start new code
            // START_ELEMENT= 1
            //
            if (isRowLevel()) {
              logRowlevel(
                  "START_ELEMENT / "
                      + vReader.getAttributeCount()
                      + " / "
                      + vReader.getNamespaceCount());
            }

            // If we start the xml element named like the return type,
            // we start a new row
            //
            if (isRowLevel()) {
              logRowlevel(CONST_V_READER_GET_LOCAL_NAME + vReader.getLocalName());
            }
            if (Utils.isEmpty(meta.getOutFieldArgumentName())) {
              // getOutFieldArgumentName() == null
              if (oneValueRowProcessing) {
                WebServiceField field =
                    meta.getFieldOutFromWsName(vReader.getLocalName(), ignoreNamespacePrefix);
                if (field != null) {
                  outputRowData[outputIndex++] = getValue(vReader.getElementText(), field);
                  putRow(data.outputRowMeta, outputRowData);
                  oneValueRowProcessing = false;
                } else {
                  if (meta.getOutFieldContainerName().equals(vReader.getLocalName())) {
                    // meta.getOutFieldContainerName() = vReader.getLocalName()
                    if (isRowLevel()) {
                      logRowlevel("OutFieldContainerName = " + meta.getOutFieldContainerName());
                    }
                    oneValueRowProcessing = true;
                  }
                }
              }
            } else {
              // getOutFieldArgumentName() != null
              if (isRowLevel()) {
                logRowlevel(CONST_OUT_FIELD_ARGUMENT_NAME + meta.getOutFieldArgumentName());
              }
              if (meta.getOutFieldArgumentName().equals(vReader.getLocalName())) {
                if (isRowLevel()) {
                  logRowlevel(CONST_V_READER_GET_LOCAL_NAME + vReader.getLocalName());
                }
                if (isRowLevel()) {
                  logRowlevel(CONST_OUT_FIELD_ARGUMENT_NAME);
                }
                if (processing) {
                  WebServiceField field =
                      meta.getFieldOutFromWsName(vReader.getLocalName(), ignoreNamespacePrefix);
                  if (field != null) {
                    int index = data.outputRowMeta.indexOfValue(field.getName());
                    if (index >= 0) {
                      outputRowData[index] = getValue(vReader.getElementText(), field);
                    }
                  }
                  processing = false;
                } else {
                  WebServiceField field =
                      meta.getFieldOutFromWsName(vReader.getLocalName(), ignoreNamespacePrefix);
                  if (meta.getFieldsOut().size() == 1 && field != null) {
                    // This can be either a simple return element, or a complex type...
                    //
                    try {
                      if (meta.isPassingInputData()) {
                        for (int i = 0; i < rowMeta.getValueMetaList().size(); i++) {
                          IValueMeta valueMeta = getInputRowMeta().getValueMeta(i);
                          outputRowData[outputIndex++] = valueMeta.cloneValueData(rowData[i]);
                        }
                      }

                      outputRowData[outputIndex++] = getValue(vReader.getElementText(), field);
                      putRow(data.outputRowMeta, outputRowData);
                    } catch (XMLStreamException e) {
                      throw new HopTransformException(
                          "Unable to get value for field ["
                              + field.getName()
                              + "].  Verify that this is not a complex data type by looking at the response XML.",
                          e);
                    }
                  } else {
                    for (WebServiceField curField : meta.getFieldsOut()) {
                      if (!Utils.isEmpty(curField.getName())) {
                        outputRowData[outputIndex++] = getValue(vReader.getElementText(), curField);
                      }
                    }
                    processing = true;
                  }
                }

              } else {
                if (isRowLevel()) {
                  logRowlevel(CONST_V_READER_GET_LOCAL_NAME + vReader.getLocalName());
                  logRowlevel(CONST_OUT_FIELD_ARGUMENT_NAME + meta.getOutFieldArgumentName());
                }
              }
            }
            break;

          case XMLStreamConstants.END_ELEMENT:
            // END_ELEMENT= 2
            if (isRowLevel()) {
              logRowlevel("END_ELEMENT");
            }
            // If we end the xml element named as the return type, we
            // finish a row
            if ((Utils.isEmpty(meta.getOutFieldArgumentName())
                && meta.getOperationName().equals(vReader.getLocalName()))) {
              oneValueRowProcessing = false;
            } else if (!Utils.isEmpty(meta.getOutFieldArgumentName())
                && meta.getOutFieldArgumentName().equals(vReader.getLocalName())) {
              putRow(data.outputRowMeta, outputRowData);
              processing = false;
            }
            break;
          case XMLStreamConstants.PROCESSING_INSTRUCTION:
            // PROCESSING_INSTRUCTION= 3
            if (isRowLevel()) {
              logRowlevel("PROCESSING_INSTRUCTION");
            }
            break;
          case XMLStreamConstants.CHARACTERS:
            // CHARACTERS= 4
            if (isRowLevel()) {
              logRowlevel("CHARACTERS");
            }
            break;
          case XMLStreamConstants.COMMENT:
            // COMMENT= 5
            if (isRowLevel()) {
              logRowlevel("COMMENT");
            }
            break;
          case XMLStreamConstants.SPACE:
            // PROCESSING_INSTRUCTION= 6
            if (isRowLevel()) {
              logRowlevel("PROCESSING_INSTRUCTION");
            }
            break;
          case XMLStreamConstants.START_DOCUMENT:
            // START_DOCUMENT= 7
            if (isRowLevel()) {
              logRowlevel("START_DOCUMENT");
            }
            if (isRowLevel()) {
              logRowlevel(vReader.getText());
            }
            break;
          case XMLStreamConstants.END_DOCUMENT:
            // END_DOCUMENT= 8
            if (isRowLevel()) {
              logRowlevel("END_DOCUMENT");
            }
            break;
          case XMLStreamConstants.ENTITY_REFERENCE:
            // ENTITY_REFERENCE= 9
            if (isRowLevel()) {
              logRowlevel("ENTITY_REFERENCE");
            }
            break;
          case XMLStreamConstants.ATTRIBUTE:
            // ATTRIBUTE= 10
            if (isRowLevel()) {
              logRowlevel("ATTRIBUTE");
            }
            break;
          case XMLStreamConstants.DTD:
            // DTD= 11
            if (isRowLevel()) {
              logRowlevel("DTD");
            }
            break;
          case XMLStreamConstants.CDATA:
            // CDATA= 12
            if (isRowLevel()) {
              logRowlevel("CDATA");
            }
            break;
          case XMLStreamConstants.NAMESPACE:
            // NAMESPACE= 13
            if (isRowLevel()) {
              logRowlevel("NAMESPACE");
            }
            break;
          case XMLStreamConstants.NOTATION_DECLARATION:
            // NOTATION_DECLARATION= 14
            if (isRowLevel()) {
              logRowlevel("NOTATION_DECLARATION");
            }
            break;
          case XMLStreamConstants.ENTITY_DECLARATION:
            // ENTITY_DECLARATION= 15
            if (isRowLevel()) {
              logRowlevel("ENTITY_DECLARATION");
            }
            break;
          default:
            break;
        }
      }
    } catch (Exception e) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "WebServices.ERROR0010.OutputParsingError", response), e);
    }
  }

  private boolean getNodeValue(
      Object[] outputRowData,
      Node node,
      WebServiceField field,
      Transformer transformer,
      boolean singleRowScenario)
      throws HopException {

    Integer outputIndex = data.indexMap.get(field.getWsName());
    if (outputIndex == null) {
      // Unknown field : don't look any further, it's not a field we want to use.
      //
      return false;
    }

    // if it's a text node or if we recognize the field type, we just grab the value
    //
    if (node.getNodeType() == Node.TEXT_NODE || !field.isComplex()) {
      Object rowValue = null;

      // See if this is a node we expect as a return value...
      //
      String textContent = node.getTextContent();
      try {
        rowValue = getValue(textContent, field);
        outputRowData[outputIndex] = rowValue;
        return true;
      } catch (Exception e) {
        throw new HopException(
            "Unable to convert value ["
                + textContent
                + "] for field ["
                + field.getWsName()
                + "], type ["
                + field.getXsdType()
                + "]",
            e);
      }
    } else if (node.getNodeType() == Node.ELEMENT_NODE) {
      // Perhaps we're dealing with complex data types.
      // Perhaps we can just ship the XML snippet over to the next transforms.
      //
      try {
        StringWriter childNodeXML = new StringWriter();
        transformer.transform(new DOMSource(node), new StreamResult(childNodeXML));
        outputRowData[outputIndex] = childNodeXML.toString();
        return true;
      } catch (Exception e) {
        throw new HopException(
            "Unable to transform DOM node with name [" + node.getNodeName() + "] to XML", e);
      }
    }

    // Nothing found, return false
    //
    return false;
  }

  private Object getValue(String vNodeValue, WebServiceField field) {
    if (vNodeValue == null) {
      return null;
    } else {
      if (XsdType.BOOLEAN.equals(field.getXsdType())) {
        return Boolean.valueOf(vNodeValue);
      } else if (XsdType.DATE.equals(field.getXsdType())) {
        try {
          return dateFormat.parse(vNodeValue);
        } catch (ParseException e) {
          logError(Const.getStackTracker(e));
          setErrors(1);
          stopAll();
          return null;
        }
      } else if (XsdType.TIME.equals(field.getXsdType())) {
        try {
          return timeFormat.parse(vNodeValue);
        } catch (ParseException e) {
          logError(Const.getStackTracker(e));
          setErrors(1);
          stopAll();
          return null;
        }
      } else if (XsdType.DATE_TIME.equals(field.getXsdType())) {
        try {
          return dateTimeFormat.parse(vNodeValue);
        } catch (ParseException e) {
          logError(Const.getStackTracker(e));
          setErrors(1);
          stopAll();
          return null;
        }
      } else if (XsdType.INTEGER.equals(field.getXsdType())
          || XsdType.SHORT.equals(field.getXsdType())
          || XsdType.INTEGER_DESC.equals(field.getXsdType())) {
        try {
          return Long.parseLong(vNodeValue);
        } catch (NumberFormatException e) {
          logError(Const.getStackTracker(e));
          setErrors(1);
          stopAll();
          return null;
        }
      } else if (XsdType.FLOAT.equals(field.getXsdType())
          || XsdType.DOUBLE.equals(field.getXsdType())) {
        try {
          return Double.parseDouble(vNodeValue);
        } catch (NumberFormatException e) {
          logError(Const.getStackTracker(e));
          setErrors(1);
          stopAll();
          return null;
        }
      } else if (XsdType.BINARY.equals(field.getXsdType())) {
        return Base64.decodeBase64(vNodeValue.getBytes());
      } else if (XsdType.DECIMAL.equals(field.getXsdType())) {
        return new BigDecimal(vNodeValue);
      } else {
        return vNodeValue;
      }
    }
  }
}
