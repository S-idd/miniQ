package dev.miniq.demo.orders;

import dev.miniq.client.MiniQException;
import dev.miniq.spring.MiniQTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Web-layer test through real Spring MVC (request binding, JSON conversion, status codes) with
 * {@link MiniQTemplate} mocked. Uses a standalone MockMvc rather than {@code @WebMvcTest}: the root
 * pom imports junit-bom 5.12.2, which lacks the JUnit API Spring Framework 7's SpringExtension needs.
 */
class OrderControllerTest {
    private final JsonMapper json = JsonMapper.builder().build();
    private final MiniQTemplate miniQ = mock(MiniQTemplate.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new OrderController(miniQ, json))
            .setMessageConverters(new JacksonJsonHttpMessageConverter(json))
            .build();

    private ResultActions postOrder(String body) throws Exception {
        return mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content(body));
    }

    @Test
    void validOrderIsPublishedAndReturns202WithOrderId() throws Exception {
        when(miniQ.send(eq("orders"), anyString())).thenReturn(7L);

        String response = postOrder("{\"customer\":\" alice \",\"item\":\"book\",\"quantity\":2}")
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").isString())
                .andReturn().getResponse().getContentAsString();

        ArgumentCaptor<String> payload = ArgumentCaptor.forClass(String.class);
        verify(miniQ).send(eq("orders"), payload.capture());
        assertThat(payload.getValue()).doesNotContain("\n", "\r");
        OrderCreated event = json.readValue(payload.getValue(), OrderCreated.class);
        assertThat(event.customer()).isEqualTo("alice");
        assertThat(event.item()).isEqualTo("book");
        assertThat(event.quantity()).isEqualTo(2);
        assertThat(event.createdAt()).isNotNull();
        UUID returnedId = UUID.fromString(json.readTree(response).get("orderId").asString());
        assertThat(event.orderId()).isEqualTo(returnedId);
    }

    @Test
    void newlinesInsideFieldsStayEscapedSoThePayloadIsOneLine() throws Exception {
        when(miniQ.send(eq("orders"), anyString())).thenReturn(0L);

        postOrder("{\"customer\":\"multi\\nline\",\"item\":\"x\",\"quantity\":1}").andExpect(status().isAccepted());

        ArgumentCaptor<String> payload = ArgumentCaptor.forClass(String.class);
        verify(miniQ).send(eq("orders"), payload.capture());
        assertThat(payload.getValue()).doesNotContain("\n", "\r");
        assertThat(json.readValue(payload.getValue(), OrderCreated.class).customer()).isEqualTo("multi\nline");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"customer\":\"\",\"item\":\"book\",\"quantity\":1}",
            "{\"customer\":\"   \",\"item\":\"book\",\"quantity\":1}",
            "{\"item\":\"book\",\"quantity\":1}",
            "{\"customer\":\"alice\",\"item\":\" \",\"quantity\":1}",
            "{\"customer\":\"alice\",\"quantity\":1}",
            "{\"customer\":\"alice\",\"item\":\"book\",\"quantity\":0}",
            "{\"customer\":\"alice\",\"item\":\"book\",\"quantity\":-3}",
            "{\"customer\":\"alice\",\"item\":\"book\"}",
            "{\"customer\":\"alice\",\"item\":\"book\",\"quantity\":\"two\"}",
            "not json",
            ""
    })
    void invalidOrdersAreRejectedWith400AndNotPublished(String body) throws Exception {
        postOrder(body).andExpect(status().isBadRequest());
        verify(miniQ, never()).send(anyString(), anyString());
    }

    @Test
    void validationMessageNamesTheField() throws Exception {
        postOrder("{\"customer\":\"alice\",\"item\":\"book\",\"quantity\":0}")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("quantity must be at least 1"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"customer", "item"})
    void fieldLongerThan100CharactersIsRejectedWith400AndNotPublished(String field) throws Exception {
        String customer = field.equals("customer") ? "a".repeat(101) : "alice";
        String item = field.equals("item") ? "a".repeat(101) : "book";

        postOrder(order(customer, item))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value(field + " must be at most 100 characters"));
        verify(miniQ, never()).send(anyString(), anyString());
    }

    @Test
    void fieldsOfExactly100CharactersAreAcceptedCountingStrippedCodePoints() throws Exception {
        when(miniQ.send(eq("orders"), anyString())).thenReturn(0L);
        // Surrounding spaces are stripped first; each emoji is one character although two UTF-16 units.
        postOrder(order("  " + "a".repeat(100) + "  ", "\uD83D\uDE00".repeat(100)))
                .andExpect(status().isAccepted());
    }

    private String order(String customer, String item) {
        return json.writeValueAsString(
                json.createObjectNode().put("customer", customer).put("item", item).put("quantity", 1));
    }

    @Test
    void connectionFailureReturns503() throws Exception {
        when(miniQ.send(eq("orders"), anyString())).thenThrow(new MiniQException("connection refused"));

        postOrder("{\"customer\":\"alice\",\"item\":\"book\",\"quantity\":1}")
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").isString());
    }

    @Test
    void brokerErrorCodeReturns503() throws Exception {
        when(miniQ.send(eq("orders"), anyString()))
                .thenThrow(new MiniQException("payload too large", "PAYLOAD_LIMIT"));

        postOrder("{\"customer\":\"alice\",\"item\":\"book\",\"quantity\":1}")
                .andExpect(status().isServiceUnavailable());
    }
}
