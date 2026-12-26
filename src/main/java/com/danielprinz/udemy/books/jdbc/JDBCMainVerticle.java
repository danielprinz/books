package com.danielprinz.udemy.books.jdbc;

import com.danielprinz.udemy.books.Book;
import com.danielprinz.udemy.books.BookRequestSupport;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.vertx.core.Future;
import io.vertx.core.VerticleBase;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;
import io.vertx.ext.web.handler.StaticHandler;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JDBCMainVerticle extends VerticleBase {

  private static final Logger LOG = LoggerFactory.getLogger(JDBCMainVerticle.class);
  private JDBCBookRepository bookRepository;

  @Override
  public Future<?> start() throws Exception {
    LOG.debug("starting...");

    final JsonObject config = config();
    final boolean seedTestData = shouldSeedTestData(config);

    return vertx.executeBlocking(() -> {
      final FluentConfiguration flywayConfig = Flyway.configure()
        .dataSource(config.getString("url"),
          config.getString("user"),
          config.getString("password"));

      if (seedTestData) {
        LOG.info("Running Flyway with test data seeding enabled...");
        flywayConfig.locations("db/migration", "db/test_data");
      } else {
        LOG.info("Running Flyway schema migrations only...");
        flywayConfig.locations("db/migration");
      }

      flywayConfig.load().migrate();
      LOG.info("Flyway migration completed. Starting HTTP server...");
      return null;
    }).compose(ignored -> startHttpServer(config));
  }

  static boolean shouldSeedTestData(final JsonObject config) {
    if (config == null) {
      return false;
    }
    final Object envValue = config.getValue("SEED_TEST_DATA");
    if (envValue != null) {
      return parseBoolean(envValue);
    }
    final JsonObject flyway = config.getJsonObject("flyway");
    if (flyway != null && flyway.containsKey("seedTestData")) {
      return parseBoolean(flyway.getValue("seedTestData"));
    }
    return false;
  }

  private static boolean parseBoolean(final Object value) {
    return value instanceof Boolean b ? b : Boolean.parseBoolean(String.valueOf(value));
  }

  private Future<?> startHttpServer(final JsonObject config) {
    //Initialize Database Connection
    bookRepository = new JDBCBookRepository(vertx, config);

    //Initialize Web Server Routes
    Router books = Router.router(vertx);
    books.route().handler(BodyHandler.create());
    books.route("/*").handler(StaticHandler.create());

    //GET /books
    getAll(books);
    //GET /books/:isbn -> fetch one book
    getBookByISBN(books);
    //POST /books
    createBook(books);
    //PUT /books/:isbn
    updateBook(books);
    //DELETE /books/:isbn
    deleteBook(books);

    BookRequestSupport.registerErrorHandler(books);

    return vertx.createHttpServer().requestHandler(books).listen(8888)
      .onSuccess(http -> LOG.info("HTTP server started on port 8888"));
  }

  private void deleteBook(final Router books) {
    books.delete("/books/:isbn").handler(req -> {
      final String isbn = req.pathParam("isbn");
      bookRepository.delete(isbn).onComplete(ar -> {
        if (ar.failed()) {
          req.fail(ar.cause());
          return;
        }
        if (ar.result() == null) {
          BookRequestSupport.sendProblem(req, HttpResponseStatus.NOT_FOUND, "Book not found!");
        } else {
          req.response()
            .putHeader(HttpHeaders.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)
            .end(new JsonObject().put("isbn", ar.result()).encode());
        }
      });
    });
  }

  private void getBookByISBN(final Router books) {
    books.get("/books/:isbn").handler(req -> {
      final String isbn = req.pathParam("isbn");
      bookRepository.get(isbn).onComplete(ar -> {
        if (ar.failed()) {
          req.fail(ar.cause());
          return;
        }
        if (ar.result() == null) {
          BookRequestSupport.sendProblem(req, HttpResponseStatus.NOT_FOUND, "Book not found!");
        } else {
          req.response()
            .putHeader(HttpHeaders.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)
            .end(ar.result().encode());
        }
      });
    });
  }

  private void updateBook(final Router books) {
    books.put("/books/:isbn").handler(req -> {
      final String isbn = req.pathParam("isbn");
      final JsonObject requestBody = BookRequestSupport.parseJsonBody(req);
      final Book book = BookRequestSupport.validateAndMapBook(requestBody);
      bookRepository.update(isbn, book).onComplete(ar -> {
        if (ar.failed()) {
          req.fail(ar.cause());
          return;
        }
        if (ar.result() == null) {
          BookRequestSupport.sendProblem(req, HttpResponseStatus.NOT_FOUND, "Book not found!");
        } else {
          req.response()
            .putHeader(HttpHeaders.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)
            .end(ar.result().encode());
        }
      });
    });
  }

  private void createBook(final Router books) {
    books.post("/books").handler(req -> {
      final JsonObject requestBody = BookRequestSupport.parseJsonBody(req);
      final Book book = BookRequestSupport.validateAndMapBook(requestBody);
      LOG.debug("Creating book: {}", requestBody);
      bookRepository.add(book).onComplete(ar -> {
        if (ar.failed()) {
          req.fail(ar.cause());
          return;
        }
        req.response()
          .putHeader(HttpHeaders.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)
          .setStatusCode(HttpResponseStatus.CREATED.code())
          .end(requestBody.encode());
      });
    });
  }

  private void getAll(final Router books) {
    books.get("/books").handler(req -> {
      bookRepository.getAll().onComplete(ar -> {
        if (ar.failed()) {
          //Forward error
          req.fail(ar.cause());
          return;
        }
        // Return response
        req.response()
          .putHeader(HttpHeaders.CONTENT_TYPE, HttpHeaderValues.APPLICATION_JSON)
          .end(ar.result().encode());
      });
    });
  }

}
