-- Fixture for the single-database GraphQL schema snapshot (tests/integration/schema_snapshot_test.go).
-- It has one example of each thing that changes the generated API, so keep it small: any change here
-- changes the snapshot. Constraints, indexes and defaults are spelled out rather than left to TiDB.

-- Single-column primary key, unique key, enum, table and column comments.
CREATE TABLE authors (
    id INT NOT NULL AUTO_INCREMENT,
    email VARCHAR(255) NOT NULL COMMENT 'Address used to sign in.',
    display_name VARCHAR(100) NOT NULL,
    bio TEXT NULL DEFAULT NULL,
    tier ENUM('free', 'paid') NOT NULL DEFAULT 'free',
    PRIMARY KEY (id),
    UNIQUE KEY uk_authors_email (email)
) COMMENT = 'People who write articles.';

-- One-to-many, a composite secondary index, a generated column and a vector column.
-- body and word_count are not indexed, so they can't be used for ordering.
CREATE TABLE articles (
    id INT NOT NULL AUTO_INCREMENT,
    author_id INT NOT NULL,
    title VARCHAR(200) NOT NULL,
    body TEXT NOT NULL,
    word_count INT NOT NULL DEFAULT 0,
    published_at DATETIME NULL DEFAULT NULL,
    title_upper VARCHAR(200) GENERATED ALWAYS AS (UPPER(title)) STORED,
    embedding VECTOR(3) NULL DEFAULT NULL,
    PRIMARY KEY (id),
    KEY idx_articles_author_published (author_id, published_at),
    CONSTRAINT fk_articles_author FOREIGN KEY (author_id) REFERENCES authors (id)
);

CREATE TABLE tags (
    id INT NOT NULL AUTO_INCREMENT,
    name VARCHAR(50) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_tags_name (name)
);

-- Pure junction: only foreign keys, so it becomes a direct many-to-many field.
CREATE TABLE article_tags (
    article_id INT NOT NULL,
    tag_id INT NOT NULL,
    PRIMARY KEY (article_id, tag_id),
    KEY idx_article_tags_tag (tag_id),
    CONSTRAINT fk_article_tags_article FOREIGN KEY (article_id) REFERENCES articles (id),
    CONSTRAINT fk_article_tags_tag FOREIGN KEY (tag_id) REFERENCES tags (id)
);

-- Attribute junction: the extra column makes it visible as its own type.
CREATE TABLE article_reviewers (
    article_id INT NOT NULL,
    author_id INT NOT NULL,
    verdict VARCHAR(20) NOT NULL,
    PRIMARY KEY (article_id, author_id),
    KEY idx_article_reviewers_author (author_id),
    CONSTRAINT fk_article_reviewers_article FOREIGN KEY (article_id) REFERENCES articles (id),
    CONSTRAINT fk_article_reviewers_author FOREIGN KEY (author_id) REFERENCES authors (id)
);

-- Composite primary key that isn't a junction.
CREATE TABLE page_views (
    region VARCHAR(10) NOT NULL,
    day DATE NOT NULL,
    views BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (region, day)
);

-- No primary key.
CREATE TABLE import_log (
    message VARCHAR(255) NOT NULL,
    logged_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    KEY idx_import_log_logged_at (logged_at)
);

-- One column for each GraphQL type mapping. The test maps external_id to UUID and level to Int.
CREATE TABLE type_samples (
    id INT NOT NULL AUTO_INCREMENT,
    string_value VARCHAR(50) NOT NULL,
    int_value INT NOT NULL,
    bigint_value BIGINT NOT NULL,
    float_value DOUBLE NOT NULL,
    decimal_value DECIMAL(10, 2) NOT NULL,
    is_active TINYINT(1) NOT NULL,
    level TINYINT(1) NOT NULL,
    json_value JSON NOT NULL,
    date_value DATE NOT NULL,
    datetime_value DATETIME NOT NULL,
    time_value TIME NOT NULL,
    year_value YEAR NOT NULL,
    enum_value ENUM('small', 'large') NOT NULL,
    set_value SET('red', 'green') NOT NULL,
    bytes_value VARBINARY(16) NOT NULL,
    external_id BINARY(16) NOT NULL,
    vector_value VECTOR(3) NOT NULL,
    PRIMARY KEY (id)
);

CREATE VIEW published_articles AS
    SELECT id, title, published_at FROM articles WHERE published_at IS NOT NULL;
