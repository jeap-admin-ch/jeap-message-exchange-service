package ch.admin.bit.jeap.messageexchange.web.api;

import ch.admin.bit.jeap.messageexchange.domain.MessageContent;
import ch.admin.bit.jeap.messageexchange.domain.MessageExchangeService;
import ch.admin.bit.jeap.messageexchange.domain.dto.MessageSearchResultDto;
import ch.admin.bit.jeap.messageexchange.domain.dto.MessageSearchResultWithContentDto;
import ch.admin.bit.jeap.messageexchange.domain.exception.MismatchedContentException;
import ch.admin.bit.jeap.messageexchange.domain.exception.MismatchedContentTypeException;
import ch.admin.bit.jeap.messageexchange.domain.xml.InvalidXMLInputException;
import ch.admin.bit.jeap.security.resource.semanticAuthentication.SemanticApplicationRole;
import ch.admin.bit.jeap.security.resource.token.JeapAuthenticationToken;
import ch.admin.bit.jeap.security.test.resource.JeapAuthenticationTestTokenBuilder;
import lombok.SneakyThrows;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.json.JsonMapper;

import javax.xml.stream.XMLStreamException;
import java.io.ByteArrayInputStream;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;
import static ch.admin.bit.jeap.messageexchange.web.api.DownloadMetrics.completedDownloads;
import static ch.admin.bit.jeap.messageexchange.web.api.HeaderNames.*;
import static ch.admin.bit.jeap.messageexchange.web.api.QueryParameterNames.QUERY_PARAM_PARTNER_EXTERNAL_REFERENCE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.*;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(controllers = {MessagePartnerV4Controller.class}, properties = {
        "jeap.messageexchange.api.media-types=application/xml,application/yaml",
})
@ActiveProfiles("controller-test")
@ContextConfiguration(classes = RestApiTestContext.class)
@AutoConfigureMockMvc
class MessagePartnerV4ControllerITTest {

    @MockitoBean
    private MessageExchangeService messageExchangeService;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private MeterRegistry meterRegistry;
    private static final String XML_CONTENT = "<content>test</content>";

    private static final SemanticApplicationRole B2B_MESSAGE_OUT_READ = SemanticApplicationRole.builder()
            .system("junit")
            .resource("b2bmessageout")
            .operation("read")
            .build();
    private static final SemanticApplicationRole B2B_MESSAGE_IN_WRITE = SemanticApplicationRole.builder()
            .system("junit")
            .resource("b2bmessagein")
            .operation("write")
            .build();

    @Test
    void putNewMessage_whenValid_thenReturnsCreated() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))
                .andExpect(status().isCreated());

        verify(messageExchangeService, times(1))
                .saveNewMessageFromPartner(eq(messageId), eq(bpId), eq("messageType"), eq(null), eq(null), any(), eq(MediaType.APPLICATION_XML_VALUE));
    }

    @Test
    void putNewMessage_whenValidContentType_thenReturnsCreated() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE), MediaType.APPLICATION_YAML_VALUE)
                .andExpect(status().isCreated());

        verify(messageExchangeService, times(1))
                .saveNewMessageFromPartner(eq(messageId), eq(bpId), eq("messageType"), eq(null), eq(null), any(), eq(MediaType.APPLICATION_YAML_VALUE));
    }

    @Test
    void putNewMessage_whenInvalidContentType_thenReturnsNotAcceptable() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE), MediaType.APPLICATION_JSON_VALUE)
                .andExpect(status().isNotAcceptable());

        verify(messageExchangeService, never()).saveNewMessageFromPartner(eq(messageId), eq(bpId), anyString(), anyString(), anyString(), any(), anyString());
    }

    @Test
    void putNewMessageWithSameMessageId_whenInvalidContent_thenReturnsConflict() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";
        String xmlContent = "dummy";
        doThrow(MismatchedContentException.checksumDoesNotMatch(UUID.randomUUID()))
                .when(messageExchangeService).saveNewMessageFromPartner(eq(messageId), eq(bpId), eq(messageType), eq(null), eq(null), any(), anyString());

        performPutMessage(messageId.toString(), bpId, messageType, xmlContent, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))
                .andExpect(status().isConflict());
    }

    @Test
    void putNewMessage_whenAuthorizedForAllBpIds_thenAccessGranted() throws Exception {
        UUID messageId = UUID.randomUUID();
        String requestBpId = UUID.randomUUID().toString(); // any business partner id
        String messageType = "messageType";

        performPutMessage(messageId.toString(), requestBpId, messageType, XML_CONTENT,
                createAuthenticationForUserRoles(B2B_MESSAGE_IN_WRITE))
                .andExpect(status().isCreated());
    }

    @Test
    void putNewMessage_whenNotAuthorizedBpRole_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))
                .andExpect(status().isForbidden());
    }

    @Test
    void putNewMessage_whenNotAuthorizedUserRole_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, createAuthenticationForUserRoles(B2B_MESSAGE_OUT_READ))
                .andExpect(status().isForbidden());
    }

    @Test
    void putNewMessage_whenNoAuthorization_thenReturnsUnauthorized() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, null)
                .andExpect(status().isUnauthorized());
    }

    @Test
    void putNewMessage_whenBpIdWrong_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId.toString(), bpId, messageType, XML_CONTENT, createAuthenticationForBpRoles("dummy", B2B_MESSAGE_IN_WRITE))
                .andExpect(status().isForbidden());

    }

    @Test
    void putNewMessage_whenMessageIdNotValid_thenReturnsBadRequest() throws Exception {
        String messageId = "dummy";
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";

        performPutMessage(messageId, bpId, messageType, XML_CONTENT, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))
                .andExpect(status().isBadRequest());
    }

    @Test
    void putNewMessage_whenXmlInvalid_thenReturnsBadRequest() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        String messageType = "messageType";
        String xmlContent = "dummy";
        doThrow(InvalidXMLInputException.invalid(UUID.randomUUID(), bpId, mock(XMLStreamException.class)))
                .when(messageExchangeService).saveNewMessageFromPartner(eq(messageId), eq(bpId), eq(messageType), eq(null), eq(null), any(), anyString());

        performPutMessage(messageId.toString(), bpId, messageType, xmlContent, createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))
                .andExpect(status().isBadRequest());
    }

    @SneakyThrows
    private ResultActions performPutMessage(String messageId, String bpId, String messageType, String xmlContent, Authentication authentication, String contentType) {
        return mockMvc.perform(
                put("/api/partner/v4/messages/{messageId}", messageId)
                        .header(HEADER_BP_ID, bpId)
                        .header(HEADER_MESSAGE_TYPE, messageType)
                        .contentType(contentType)
                        .content(xmlContent)
                        .with(csrf()) // needed because in this test no bearer token is provided, just the final Spring authentication
                        .with(authentication(authentication)));
    }

    @SneakyThrows
    private ResultActions performPutMessage(String messageId, String bpId, String messageType, String xmlContent, Authentication authentication) {
        return performPutMessage(messageId, bpId, messageType, xmlContent, authentication, MediaType.APPLICATION_XML_VALUE);
    }

    @Test
    void getMessage_bpIdMissing_thenReturnsBadRequest() throws Exception {
        UUID messageId = UUID.randomUUID();

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .contentType(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForBpRoles(UUID.randomUUID().toString(), B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isBadRequest());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessage_notAuthorizedBpRole_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessage_notAuthorizedUserRole_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForUserRoles(B2B_MESSAGE_IN_WRITE))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessage_wrongBpId_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, UUID.randomUUID())
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForBpRoles("dummy", B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessage_withoutAuthentication_thenReturnsUnauthorized() throws Exception {
        UUID messageId = UUID.randomUUID();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, UUID.randomUUID().toString())
                                .contentType(MediaType.APPLICATION_XML_VALUE))
                .andExpect(status().isUnauthorized());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessage_whenAuthorizedForAllBpIds_thenAccessGranted() throws Exception {
        UUID messageId = UUID.randomUUID();
        String requestBpId = UUID.randomUUID().toString(); // any business partner id
        MessageContent messageContent = new MessageContent(new ByteArrayInputStream("123".getBytes(UTF_8)), 3);
        MessageSearchResultWithContentDto message= new MessageSearchResultWithContentDto(messageId, messageContent,null, null, null);
        when(messageExchangeService.getMessageFromInternalApplication(requestBpId, messageId, MediaType.APPLICATION_XML_VALUE))
                .thenReturn(Optional.of(message));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, requestBpId)
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForUserRoles(B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk());
    }

    @Test
    void getMessage_whenPresent_thenReturnsContent() throws Exception {
        double completedDownloadsBefore = completedDownloads(meterRegistry, "partner_v4");
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        MessageContent messageContent = new MessageContent(new ByteArrayInputStream("123".getBytes(UTF_8)), 3);
        MessageSearchResultWithContentDto message = new MessageSearchResultWithContentDto(messageId, messageContent,null, null, null);
        when(messageExchangeService.getMessageFromInternalApplication(bpId, messageId, MediaType.APPLICATION_XML_VALUE))
                .thenReturn(Optional.of(message));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(header().doesNotExist(HEADER_MES_METADATA))
                .andExpect(header().doesNotExist(HEADER_PARTNER_TOPIC))
                .andExpect(header().doesNotExist(HEADER_PARTNER_EXTERNAL_REFERENCE));

        verify(messageExchangeService, times(1))
                .getMessageFromInternalApplication(bpId, messageId, MediaType.APPLICATION_XML_VALUE);

        // the download is monitored with the api tag of this endpoint
        assertThat(completedDownloads(meterRegistry, "partner_v4")).isEqualTo(completedDownloadsBefore + 1);
    }

    @Test
    void getMessage_whenPresentWithAllHeaders_thenReturnsContent() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        MessageContent messageContent = new MessageContent(new ByteArrayInputStream("123".getBytes(UTF_8)), 3);
        Map<String, String> metadata = Map.of("myKey", "myValue", "foo", "bar");
        String metadataBase64 = Base64.getEncoder().encodeToString(new JsonMapper().writeValueAsString(metadata).getBytes());
        MessageSearchResultWithContentDto message = new MessageSearchResultWithContentDto(messageId, messageContent,"myTopic", "externalReference", metadata);
        when(messageExchangeService.getMessageFromInternalApplication(bpId, messageId, MediaType.APPLICATION_XML_VALUE))
                .thenReturn(Optional.of(message));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(header().string(HEADER_MES_METADATA, metadataBase64))
                .andExpect(header().string(HEADER_PARTNER_TOPIC, "myTopic"))
                .andExpect(header().string(HEADER_PARTNER_EXTERNAL_REFERENCE, "externalReference"));

        verify(messageExchangeService, times(1))
                .getMessageFromInternalApplication(bpId, messageId, MediaType.APPLICATION_XML_VALUE);
    }


    @Test
    void getMessage_whenAcceptHeaderNotPresent_thenReturnsBadRequest() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        MessageContent messageContent = new MessageContent(new ByteArrayInputStream("123".getBytes(UTF_8)), 3);
        when(messageExchangeService.getMessageContentFromInternalApplication(bpId, messageId, MediaType.APPLICATION_XML_VALUE))
                .thenReturn(Optional.of(messageContent));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isBadRequest());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(), anyString());
    }

    @Test
    void getMessage_whenContentTypeMismatch_thenReturnsNotAcceptable() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        when(messageExchangeService.getMessageFromInternalApplication(bpId, messageId, MediaType.APPLICATION_JSON_VALUE))
                .thenThrow(MismatchedContentTypeException.requestedContentTypeIncorrect(messageId, bpId, MediaType.APPLICATION_JSON_VALUE));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .accept(MediaType.APPLICATION_JSON_VALUE)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isNotAcceptable());
    }

    @Test
    void getMessage_whenNotPresent_thenReturnsNotFound() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .accept(MediaType.APPLICATION_XML_VALUE)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isNotFound());

        verify(messageExchangeService, times(1))
                .getMessageFromInternalApplication(bpId, messageId, MediaType.APPLICATION_XML_VALUE);
    }

    @Test
    void getMessages_bpIdMissing_thenReturnsBadRequest() throws Exception {
        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .with(authentication(createAuthenticationForBpRoles(UUID.randomUUID().toString(), B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isBadRequest());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessages_notAuthorizedBpRole_thenReturnsForbidden() throws Exception {
        String bpId = UUID.randomUUID().toString();
        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessages_notAuthorizedUserRole_thenReturnsForbidden() throws Exception {
        String bpId = UUID.randomUUID().toString();
        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForUserRoles(B2B_MESSAGE_IN_WRITE))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessages_wrongBpId_thenReturnsForbidden() throws Exception {
        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .header(HEADER_BP_ID, UUID.randomUUID())
                                .with(authentication(createAuthenticationForBpRoles("dummy", B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessages_withoutAuthentication_thenReturnsUnauthorized() throws Exception {
        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .header(HEADER_BP_ID, UUID.randomUUID().toString()))
                .andExpect(status().isUnauthorized());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getMessages_whenRequestOkWithTrailingSlash_thenReturnsResults() throws Exception {
        String bpId = UUID.randomUUID().toString();
        UUID message1Id = UUID.randomUUID();
        UUID message2Id = UUID.randomUUID();
        when(messageExchangeService.getMessages(bpId, null, null, null, null, null, 1000))
                .thenReturn(List.of(new MessageSearchResultDto(message1Id, "type1", MediaType.APPLICATION_XML_VALUE, null, null, null, null),
                        new MessageSearchResultDto(message2Id, "type2", MediaType.APPLICATION_XML_VALUE, "groupId2", "partnerTopic2", null, null)));

        mockMvc.perform(
                        get("/api/partner/v4/messages/")
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string("{\"messages\":[{\"messageId\":\"" + message1Id +
                                            "\",\"messageType\":\"type1\",\"contentType\":\"application/xml\"},{\"messageId\":\"" + message2Id +
                                            "\",\"messageType\":\"type2\",\"groupId\":\"groupId2\",\"partnerTopic\":\"partnerTopic2\",\"contentType\":\"application/xml\"}]}"));

        verify(messageExchangeService, times(1)).getMessages(bpId, null, null, null, null, null, 1000);
    }

    @Test
    void getMessages_whenRequestOkWithMultipleContentTypes_thenReturnsResults() throws Exception {
        String bpId = UUID.randomUUID().toString();
        UUID message1Id = UUID.randomUUID();
        UUID message2Id = UUID.randomUUID();
        when(messageExchangeService.getMessages(bpId, null, null, null, null, null, 1000))
                .thenReturn(List.of(new MessageSearchResultDto(message1Id, "type1", MediaType.APPLICATION_XML_VALUE, null, null, null, null),
                        new MessageSearchResultDto(message2Id, "type2", MediaType.APPLICATION_YAML_VALUE, "groupId2", "partnerTopic2", null, null)));

        mockMvc.perform(
                        get("/api/partner/v4/messages/")
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string("{\"messages\":[{\"messageId\":\"" + message1Id +
                                            "\",\"messageType\":\"type1\",\"contentType\":\"application/xml\"},{\"messageId\":\"" + message2Id +
                                            "\",\"messageType\":\"type2\",\"groupId\":\"groupId2\",\"partnerTopic\":\"partnerTopic2\",\"contentType\":\"application/yaml\"}]}"));

        verify(messageExchangeService, times(1)).getMessages(bpId, null, null, null, null, null, 1000);
    }

    @Test
    void getMessages_whenRequestOkWithAllHeaders_thenReturnsResults() throws Exception {
        String bpId = UUID.randomUUID().toString();
        UUID message1Id = UUID.randomUUID();
        UUID message2Id = UUID.randomUUID();

        Map<String, String> metadata1 = Map.of("myKey", "myValue", "foo", "bar");
        Map<String, String> metadata2 = Map.of("test1", "test2", "test3", "test4");

        when(messageExchangeService.getMessages(bpId, null, null, null, null, "extRef", 1000))
                .thenReturn(List.of(new MessageSearchResultDto(message1Id, "type1", MediaType.APPLICATION_XML_VALUE, null, null, "ext1", metadata1),
                        new MessageSearchResultDto(message2Id, "type2", MediaType.APPLICATION_YAML_VALUE, "groupId2", "partnerTopic2", "ext2", metadata2)));

        mockMvc.perform(
                        get("/api/partner/v4/messages/")
                                .header(HEADER_BP_ID, bpId)
                                .param(QUERY_PARAM_PARTNER_EXTERNAL_REFERENCE, "extRef")
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string(
                        "{\"messages\":[{\"messageId\":\"" + message1Id + "\",\"messageType\":\"type1\",\"contentType\":\"application/xml\",\"partnerExternalReference\":\"ext1\",\"metadata\":{\"foo\":\"bar\",\"myKey\":\"myValue\"}}," +
                                "{\"messageId\":\"" + message2Id + "\",\"messageType\":\"type2\",\"groupId\":\"groupId2\",\"partnerTopic\":\"partnerTopic2\",\"contentType\":\"application/yaml\",\"partnerExternalReference\":\"ext2\",\"metadata\":{\"test1\":\"test2\",\"test3\":\"test4\"}}]}"));

        verify(messageExchangeService, times(1)).getMessages(bpId, null, null, null, null, "extRef", 1000);
    }

    @Test
    void getMessages_whenRequestWithAllParamsOk_thenReturnsResults() throws Exception {
        String bpId = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        String topicName = "topicName";
        String groupId = "groupId";
        UUID lastMessageId = UUID.randomUUID();
        String partnerTopic = "partnerTopic";
        int size = 3;

        when(messageExchangeService.getMessages(bpId, topicName, groupId, lastMessageId, partnerTopic, null, size))
                .thenReturn(List.of(new MessageSearchResultDto(messageId, "type", MediaType.APPLICATION_XML_VALUE, null, null, null, null)));

        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .header(HEADER_BP_ID, bpId)
                                .param("topicName", topicName)
                                .param("groupId", groupId)
                                .param("lastMessageId", lastMessageId.toString())
                                .param("partnerTopic", partnerTopic)
                                .param("size", String.valueOf(size))
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string("{\"messages\":[{\"messageId\":\"" + messageId + "\",\"messageType\":\"type\",\"contentType\":\"application/xml\"}]}"));

        verify(messageExchangeService, times(1)).getMessages(bpId, topicName, groupId, lastMessageId, partnerTopic, null, size);
    }

    @Test
    void getMessages_whenRequestOkButNoResults_thenReturnsEmptyList() throws Exception {
        String bpId = UUID.randomUUID().toString();
        when(messageExchangeService.getMessages(bpId, null, null, null, null, null, 1000)).thenReturn(List.of());

        mockMvc.perform(
                        get("/api/partner/v4/messages")
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string("{\"messages\":[]}"));

        verify(messageExchangeService, times(1)).getMessages(bpId, null, null, null, null, null, 1000);
    }

    @Test
    void getNextMessage_bpIdMissing_thenReturnsBadRequest() throws Exception {
        UUID messageId = UUID.randomUUID();

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .with(authentication(createAuthenticationForBpRoles(UUID.randomUUID().toString(), B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isBadRequest());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getNextMessage_notAuthorizedBpRole_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_IN_WRITE))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getNextMessage_notAuthorizedUserRole_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        String bpId = UUID.randomUUID().toString();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForUserRoles(B2B_MESSAGE_IN_WRITE))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getNextMessage_wrongBpId_thenReturnsForbidden() throws Exception {
        UUID messageId = UUID.randomUUID();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .header(HEADER_BP_ID, UUID.randomUUID())
                                .with(authentication(createAuthenticationForBpRoles("dummy", B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isForbidden());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getNextMessage_withoutAuthentication_thenReturnsUnauthorized() throws Exception {
        UUID messageId = UUID.randomUUID();
        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .header(HEADER_BP_ID, UUID.randomUUID().toString()))
                .andExpect(status().isUnauthorized());

        verify(messageExchangeService, never()).getMessageContentFromInternalApplication(anyString(), any(UUID.class));
    }

    @Test
    void getNextMessage_whenRequestOk_thenReturnsResult() throws Exception {
        double completedDownloadsBefore = completedDownloads(meterRegistry, "partner_v4");
        String bpId = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        byte[] bytes = "<content>test</content>".getBytes(UTF_8);
        MessageContent message = new MessageContent(new ByteArrayInputStream(bytes), bytes.length);
        UUID messageIdFromDatabase = UUID.randomUUID();
        MessageSearchResultWithContentDto messageSearchResultWithContentDto = new MessageSearchResultWithContentDto(messageIdFromDatabase, message,null, null, null);
        when(messageExchangeService.getNextMessageFromInternalApplication(messageId, bpId, null, null, null)).thenReturn(Optional.of(messageSearchResultWithContentDto));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string("<content>test</content>"))
                .andExpect(header().string(HEADER_MESSAGE_ID, messageIdFromDatabase.toString()))
                .andExpect(header().doesNotExist(HEADER_MES_METADATA))
                .andExpect(header().doesNotExist(HEADER_PARTNER_TOPIC))
                .andExpect(header().doesNotExist(HEADER_PARTNER_EXTERNAL_REFERENCE));

        verify(messageExchangeService, times(1)).getNextMessageFromInternalApplication(messageId, bpId, null, null, null);

        // the download is monitored with the api tag of this endpoint
        assertThat(completedDownloads(meterRegistry, "partner_v4")).isEqualTo(completedDownloadsBefore + 1);
    }

    @Test
    void getNextMessage_whenRequestOkWithAllHeaders_thenReturnsResult() throws Exception {
        String bpId = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        byte[] bytes = "<content>test</content>".getBytes(UTF_8);
        MessageContent message = new MessageContent(new ByteArrayInputStream(bytes), bytes.length);
        UUID messageIdFromDatabase = UUID.randomUUID();
        Map<String, String> metadata = Map.of("myKey", "myValue", "foo", "bar");
        String metadataBase64 = Base64.getEncoder().encodeToString(new JsonMapper().writeValueAsString(metadata).getBytes());
        MessageSearchResultWithContentDto messageSearchResultWithContentDto = new MessageSearchResultWithContentDto(messageIdFromDatabase, message,"myTopic", "extRef", metadata);
        when(messageExchangeService.getNextMessageFromInternalApplication(messageId, bpId, null, null, "extRef")).thenReturn(Optional.of(messageSearchResultWithContentDto));

        mockMvc.perform(
                        get("/api/partner/v4/messages/{messageId}/next", messageId)
                                .header(HEADER_BP_ID, bpId)
                                .param(QUERY_PARAM_PARTNER_EXTERNAL_REFERENCE, "extRef")
                                .with(authentication(createAuthenticationForBpRoles(bpId, B2B_MESSAGE_OUT_READ))))
                .andExpect(status().isOk())
                .andExpect(content().string("<content>test</content>"))
                .andExpect(header().string(HEADER_MESSAGE_ID, messageIdFromDatabase.toString()))
                .andExpect(header().string(HEADER_MES_METADATA, metadataBase64))
                .andExpect(header().string(HEADER_PARTNER_TOPIC, "myTopic"))
                .andExpect(header().string(HEADER_PARTNER_EXTERNAL_REFERENCE, "extRef"));

        verify(messageExchangeService, times(1)).getNextMessageFromInternalApplication(messageId, bpId, null, null, "extRef");
    }

    private JeapAuthenticationToken createAuthenticationForBpRoles(String bpId, SemanticApplicationRole... roles) {
        return JeapAuthenticationTestTokenBuilder.create()
                .withBusinessPartnerRoles(bpId, roles)
                .build();
    }

    private JeapAuthenticationToken createAuthenticationForUserRoles(SemanticApplicationRole... roles) {
        return JeapAuthenticationTestTokenBuilder.create()
                .withUserRoles(roles)
                .build();
    }
}
