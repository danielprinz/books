package com.danielprinz.udemy.books;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.vertx.core.buffer.Buffer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.codec.BodyCodec;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;

@ExtendWith(VertxExtension.class)
public class TestMainVerticle {

  @BeforeEach
  void deploy_verticle(Vertx vertx, VertxTestContext testContext) {
    vertx.deployVerticle(new MainVerticle()).onComplete(testContext.succeeding(id -> testContext.completeNow()));
  }

  @Test
  void testCreateBook(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject newBook = new JsonObject()
      .put("isbn", 111222333L)
      .put("title", "Learn Vert.x");

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(newBook).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(201, response.statusCode());
        JsonObject created = response.body();
        assertEquals(111222333L, created.getLong("isbn"));
        assertEquals("Learn Vert.x", created.getString("title"));
        testContext.completeNow();
      })));
  }

  @Test
  void testGetAllBooks(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    
    JsonObject newBook = new JsonObject().put("isbn", 999999999L).put("title", "Test Book");
    client.post(8888, "localhost", "/books")
      .sendJsonObject(newBook).onComplete(testContext.succeeding(postResponse -> {
        client.get(8888, "localhost", "/books")
          .as(BodyCodec.jsonArray())
          .send().onComplete(testContext.succeeding(response -> testContext.verify(() -> {
            assertEquals(200, response.statusCode());
            JsonArray books = response.body();
            assertEquals(3, books.size()); // 2 default + 1 new
            testContext.completeNow();
          })));
      }));
  }

  @Test
  void testUpdateBook(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    
    JsonObject newBook = new JsonObject().put("isbn", 123L).put("title", "Old Title");
    client.post(8888, "localhost", "/books")
      .sendJsonObject(newBook).onComplete(testContext.succeeding(postResponse -> {
        JsonObject updatedBook = new JsonObject().put("isbn", 123L).put("title", "New Title");
        client.put(8888, "localhost", "/books/123")
          .as(BodyCodec.jsonObject())
          .sendJsonObject(updatedBook).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
            assertEquals(200, response.statusCode());
            JsonObject returnedBook = response.body();
            assertEquals(123L, returnedBook.getLong("isbn"));
            assertEquals("New Title", returnedBook.getString("title"));
            testContext.completeNow();
          })));
      }));
  }

  @Test
  void testDeleteBook(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    
    JsonObject newBook = new JsonObject().put("isbn", 456L).put("title", "To Be Deleted");
    client.post(8888, "localhost", "/books")
      .sendJsonObject(newBook).onComplete(testContext.succeeding(postResponse -> {
        client.delete(8888, "localhost", "/books/456")
          .as(BodyCodec.jsonObject())
          .send().onComplete(testContext.succeeding(response -> testContext.verify(() -> {
            assertEquals(200, response.statusCode());
            JsonObject deletedBook = response.body();
            assertEquals(456L, deletedBook.getLong("isbn"));
            testContext.completeNow();
          })));
      }));
  }

  @Test
  void testGetBookByIsbnNotFound(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);

    client.get(8888, "localhost", "/books/999")
      .as(BodyCodec.jsonObject())
      .send().onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(404, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        assertEquals("Book not found!", response.body().getString("error"));
        assertEquals(404, response.body().getInteger("status"));
        testContext.completeNow();
      })));
  }

  @Test
  void testGetBookByIsbnInvalid(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);

    client.get(8888, "localhost", "/books/abc")
      .as(BodyCodec.jsonObject())
      .send().onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }

  @Test
  void testUpdateBookNotFound(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject payload = new JsonObject().put("isbn", 999L).put("title", "Missing");

    client.put(8888, "localhost", "/books/999")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(payload).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(404, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        assertEquals("Book not found!", response.body().getString("error"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookDuplicateIsbn(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject duplicate = new JsonObject().put("isbn", 1L).put("title", "Duplicate");

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(duplicate).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(409, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        assertEquals(409, response.body().getInteger("status"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookMalformedJson(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);

    client.post(8888, "localhost", "/books")
      .putHeader("Content-Type", "application/json")
      .as(BodyCodec.jsonObject())
      .sendBuffer(Buffer.buffer("{not-json"))
      .onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookEmptyBody(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .send()
      .onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookBlankTitle(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject invalid = new JsonObject().put("isbn", 777L).put("title", "   ");

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(invalid).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookTitleTooLong(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject invalid = new JsonObject().put("isbn", 778L).put("title", "a".repeat(101));

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(invalid).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookNegativeIsbn(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject invalid = new JsonObject().put("isbn", -5L).put("title", "Valid Title");

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(invalid).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }

  @Test
  void testCreateBookMissingIsbn(Vertx vertx, VertxTestContext testContext) {
    WebClient client = WebClient.create(vertx);
    JsonObject invalid = new JsonObject().put("title", "Valid Title");

    client.post(8888, "localhost", "/books")
      .as(BodyCodec.jsonObject())
      .sendJsonObject(invalid).onComplete(testContext.succeeding(response -> testContext.verify(() -> {
        assertEquals(400, response.statusCode());
        assertEquals(BookRequestSupport.PROBLEM_JSON, response.getHeader("Content-Type"));
        testContext.completeNow();
      })));
  }
}
