CREATE TABLE regions (id INT NOT NULL PRIMARY KEY, name VARCHAR(50) NOT NULL);

CREATE TABLE companies (
    id INT NOT NULL PRIMARY KEY,
    region_id INT NOT NULL,
    name VARCHAR(50) NOT NULL,
    CONSTRAINT fk_companies_region FOREIGN KEY (region_id) REFERENCES regions (id)
);

CREATE TABLE users (
    id INT NOT NULL PRIMARY KEY,
    company_id INT NOT NULL,
    name VARCHAR(50) NOT NULL,
    CONSTRAINT fk_users_company FOREIGN KEY (company_id) REFERENCES companies (id)
);

CREATE TABLE orders (
    id INT NOT NULL PRIMARY KEY,
    user_id INT NOT NULL,
    total INT NOT NULL,
    CONSTRAINT fk_orders_user FOREIGN KEY (user_id) REFERENCES users (id)
);

-- Two links to one table.
CREATE TABLE posts (
    id INT NOT NULL PRIMARY KEY,
    author_id INT NOT NULL,
    editor_id INT NULL,
    CONSTRAINT fk_posts_author FOREIGN KEY (author_id) REFERENCES users (id),
    CONSTRAINT fk_posts_editor FOREIGN KEY (editor_id) REFERENCES users (id)
);

-- Pure junction (many-to-many).
CREATE TABLE tags (id INT NOT NULL PRIMARY KEY, name VARCHAR(50) NOT NULL);
CREATE TABLE company_tags (
    company_id INT NOT NULL,
    tag_id INT NOT NULL,
    PRIMARY KEY (company_id, tag_id),
    CONSTRAINT fk_company_tags_company FOREIGN KEY (company_id) REFERENCES companies (id),
    CONSTRAINT fk_company_tags_tag FOREIGN KEY (tag_id) REFERENCES tags (id)
);

-- Attribute junction (edge list).
CREATE TABLE people (id INT NOT NULL PRIMARY KEY, name VARCHAR(50) NOT NULL);
CREATE TABLE memberships (
    company_id INT NOT NULL,
    person_id INT NOT NULL,
    role_level VARCHAR(20) NOT NULL,
    PRIMARY KEY (company_id, person_id),
    CONSTRAINT fk_memberships_company FOREIGN KEY (company_id) REFERENCES companies (id),
    CONSTRAINT fk_memberships_person FOREIGN KEY (person_id) REFERENCES people (id)
);

-- Junction to a table with a composite key.
CREATE TABLE places (
    country INT NOT NULL,
    city INT NOT NULL,
    name VARCHAR(50) NOT NULL,
    PRIMARY KEY (country, city)
);
CREATE TABLE company_places (
    company_id INT NOT NULL,
    place_country INT NOT NULL,
    place_city INT NOT NULL,
    PRIMARY KEY (company_id, place_country, place_city),
    CONSTRAINT fk_company_places_company FOREIGN KEY (company_id) REFERENCES companies (id),
    CONSTRAINT fk_company_places_place FOREIGN KEY (place_country, place_city) REFERENCES places (country, city)
);
CREATE TABLE visits (
    person_id INT NOT NULL,
    place_country INT NOT NULL,
    place_city INT NOT NULL,
    notes VARCHAR(50) NOT NULL,
    PRIMARY KEY (person_id, place_country, place_city),
    CONSTRAINT fk_visits_person FOREIGN KEY (person_id) REFERENCES people (id),
    CONSTRAINT fk_visits_place FOREIGN KEY (place_country, place_city) REFERENCES places (country, city)
);
