package com.danielprinz.udemy.books;

import io.netty.handler.codec.http.HttpResponseStatus;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RequestBody;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class BookRequestSupport {

  public static final String PROBLEM_JSON = "application/problem+json";
  public static final int MAX_TITLE_LENGTH = 100;
  private static final Logger LOG = LoggerFactory.getLogger(BookRequestSupport.class);

  private BookRequestSupport() {
  }

  public static long parseIsbn(final String rawIsbn) {
    if (rawIsbn == null || rawIsbn.isBlank()) {
      throw new IllegalArgumentException("ISBN is required.");
    }
    final long isbn;
    try {
      isbn = Long.parseLong(rawIsbn.trim());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("ISBN must be a valid positive integer.", e);
    }
    if (isbn <= 0) {
      throw new IllegalArgumentException("ISBN must be a positive integer.");
    }
    return isbn;
  }

  public static JsonObject parseJsonBody(final RoutingContext req) {
    final RequestBody body = req.body();
    if (body == null || body.isEmpty()) {
      throw new IllegalArgumentException("Request body must be a valid JSON object.");
    }
    final JsonObject json = body.asJsonObject();
    if (json == null) {
      throw new IllegalArgumentException("Request body must be a valid JSON object.");
    }
    return json;
  }

  public static Book validateAndMapBook(final JsonObject requestBody) {
    if (requestBody == null) {
      throw new IllegalArgumentException("Request body must be a valid JSON object.");
    }
    final long isbn = parseJsonIsbn(requestBody.getValue("isbn"));
    final Object rawTitle = requestBody.getValue("title");
    if (!(rawTitle instanceof String title)) {
      throw new IllegalArgumentException("Title is required and must be a string.");
    }
    if (title.isBlank()) {
      throw new IllegalArgumentException("Title must not be blank.");
    }
    if (title.length() > MAX_TITLE_LENGTH) {
      throw new IllegalArgumentException("Title must not exceed " + MAX_TITLE_LENGTH + " characters.");
    }
    return new Book(isbn, title);
  }

  private static long parseJsonIsbn(final Object rawIsbn) {
    if (rawIsbn == null) {
      throw new IllegalArgumentException("ISBN is required.");
    }
    if (rawIsbn instanceof Integer || rawIsbn instanceof Long || rawIsbn instanceof Short || rawIsbn instanceof Byte) {
      final long isbn = ((Number) rawIsbn).longValue();
      if (isbn <= 0) {
        throw new IllegalArgumentException("ISBN must be a positive integer.");
      }
      return isbn;
    }
    if (rawIsbn instanceof String s) {
      return parseIsbn(s);
    }
    throw new IllegalArgumentException("ISBN must be a valid positive integer.");
  }

  public static void sendProblem(final RoutingContext req, final HttpResponseStatus status, final String detail) {
    if (req.response().ended()) {
      return;
    }
    final JsonObject problem = new JsonObject()
      .put("type", "about:blank")
      .put("title", status.reasonPhrase())
      .put("status", status.code())
      .put("detail", detail)
      .put("error", detail);
    req.response()
      .putHeader(HttpHeaders.CONTENT_TYPE, PROBLEM_JSON)
      .setStatusCode(status.code())
      .end(problem.encode());
  }

  public static void registerErrorHandler(final Router router) {
    router.errorHandler(500, event -> {
      final Throwable failure = event.failure();
      if (failure instanceof IllegalArgumentException) {
        LOG.warn("Bad request: {}", failure.getMessage());
        sendProblem(event, HttpResponseStatus.BAD_REQUEST,
          safeMessage(failure, "Invalid request."));
        return;
      }
      if (failure instanceof DecodeException) {
        LOG.warn("Malformed JSON request body: {}", failure.getMessage());
        sendProblem(event, HttpResponseStatus.BAD_REQUEST, "Malformed JSON request body.");
        return;
      }
      if (failure instanceof ConflictException) {
        LOG.warn("Conflict: {}", failure.getMessage());
        sendProblem(event, HttpResponseStatus.CONFLICT,
          safeMessage(failure, "Resource conflict."));
        return;
      }
      LOG.error("Unhandled failure", failure);
      sendProblem(event, HttpResponseStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred.");
    });
  }

  private static String safeMessage(final Throwable failure, final String fallback) {
    final String message = failure.getMessage();
    return (message == null || message.isBlank()) ? fallback : message;
  }

  public static class ConflictException extends RuntimeException {
    public ConflictException(final String message) {
      super(message);
    }

    public ConflictException(final String message, final Throwable cause) {
      super(message, cause);
    }
  }
}
