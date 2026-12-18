package ch.admin.bit.jeap.messageexchange.web.api;

import ch.admin.bit.jeap.messageexchange.domain.Message;
import ch.admin.bit.jeap.messageexchange.domain.MessageExchangeService;
import ch.admin.bit.jeap.messageexchange.domain.exception.MismatchedContentTypeException;
import ch.admin.bit.jeap.messageexchange.web.api.exception.InvalidMetadataException;
import ch.admin.bit.jeap.messageexchange.web.api.exception.UnsupportedMediaTypeException;
import ch.admin.bit.jeap.messageexchange.web.api.mdc.MessageIdBpIdMdcCloseable;
import ch.admin.bit.jeap.messageexchange.web.api.stream.ControllerStreams;
import ch.admin.bit.jeap.messageexchange.web.api.stream.DownloadMonitor;
import io.micrometer.core.annotation.Timed;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.util.StringUtils;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

import static ch.admin.bit.jeap.messageexchange.web.api.HeaderNames.*;

@RestController
@RequestMapping("/api/internal/v3/messages")
@RequiredArgsConstructor
@Slf4j
@Validated
public class MessageInternalV3Controller {

    private final MessageExchangeService messageExchangeService;
    private final ControllerStreams controllerStreams;
    private final DownloadMonitor downloadMonitor;
    private final MetadataConverter metadataConverter;

    @PutMapping(value = "/{messageId}")
    @Operation(summary = "Sends a new message to a business partner",
            requestBody = @RequestBody(description = "Message",
                    required = true, content = @Content(mediaType = "*/*", schema = @Schema(name = "string"))))
    @PreAuthorize(Roles.HAS_ROLE_WRITE_MESSAGE_OUT)
    @Timed(value = "jeap_mes_internal_controller_send_message", description = "Time taken to send a message", extraTags = {"api", "internal_v3"}, percentiles = {0.5, 0.8, 0.95, 0.99})
    public ResponseEntity<Void> sendMessage(
            @PathVariable("messageId") @Parameter(description = "Message identification as UUID 12345678-1234-1234-1234-123456789012") UUID messageId,
            @RequestHeader(value = HEADER_BP_ID) @Parameter(description = "Receiving partner identification") String bpId,
            @RequestParam("topicName") @Parameter(description = "Publish the message into a certain topic") String topicName,
            @RequestParam(value = "groupId", required = false) @Parameter(description = "Grouping identifier to group multiple messages") String groupId,
            @RequestHeader(value = HEADER_MESSAGE_TYPE) @Parameter(description = "Business type definition of the message body") String messageType,
            @RequestHeader(value = HEADER_PARTNER_TOPIC, required = false) @Parameter(description = "Partner Topic") String partnerTopic,
            @RequestHeader(HttpHeaders.CONTENT_TYPE) @Parameter(description = "Content-Type of the message body") String contentTypeHeader,
            @RequestHeader(value = HEADER_PARTNER_EXTERNAL_REFERENCE, required = false) @Parameter(description = "Partner External Reference") String partnerExternalReference,
            @RequestHeader(value = HEADER_MES_METADATA, required = false) @Parameter(description = "Metadata") String metadata,
            HttpServletRequest request) throws IOException, UnsupportedMediaTypeException, InvalidMetadataException {
        String contentType = controllerStreams.validateContentType(contentTypeHeader);

        try (var _ = MessageIdBpIdMdcCloseable.mdcMessageIdAndBpId(messageId, bpId)) {
            Message message = Message.builder()
                    .messageId(messageId)
                    .bpId(bpId)
                    .topicName(topicName)
                    .groupId(groupId)
                    .messageType(messageType)
                    .partnerTopic(partnerTopic)
                    .contentType(contentType)
                    .partnerExternalReference(partnerExternalReference)
                    .metadata(getMetadataAsJson(metadata))
                    .build();

            log.info("Send new message {} with size {} to partner", message, request.getContentLength());

            messageExchangeService.saveNewMessageFromInternalApplication(message, controllerStreams.getRequestContent(request));
            log.debug("Message with messageId {} successfully saved", messageId);
            return new ResponseEntity<>(HttpStatus.CREATED);
        }
    }

    private Map<String,String> getMetadataAsJson(String metadata) throws InvalidMetadataException {
        if (StringUtils.hasText(metadata)) {
            return metadataConverter.convertToJson(metadata);
        }
        return Map.of();
    }

    @GetMapping(value = "/{messageId}")
    @Operation(summary = "Receive a message from a partner with the messageId",
            responses = @ApiResponse(responseCode = "403", description = "Not delivering because of the malware scan status")
    )
    @PreAuthorize(Roles.HAS_ROLE_READ_MESSAGE_IN)
    @Timed(value = "jeap_mes_internal_controller_get_message", description = "Time taken to retrieve a message", extraTags = {"api", "internal_v3"}, percentiles = {0.5, 0.8, 0.95, 0.99})
    public ResponseEntity<InputStreamResource> getMessage(@PathVariable("messageId") @Parameter(description = "Message identification as UUID 12345678-1234-1234-1234-123456789012") UUID messageId,
                                                          @RequestHeader(HttpHeaders.ACCEPT) @Parameter(description = "Content-Type of the message body") String accept) throws MismatchedContentTypeException {
        try (var _ = MessageIdBpIdMdcCloseable.mdcMessageId(messageId)) {
            log.debug("Received get message request for messageId {}", messageId);
            return messageExchangeService.getMessageFromPartner(messageId, accept)
                    .map(content -> ControllerStreams.toResponseEntityWithoutResponseHeaders(
                            downloadMonitor.monitor(content, DownloadMonitor.API_INTERNAL_V3, messageId)))
                    .orElseGet(() -> new ResponseEntity<>(HttpStatus.NOT_FOUND));
        }
    }
}
