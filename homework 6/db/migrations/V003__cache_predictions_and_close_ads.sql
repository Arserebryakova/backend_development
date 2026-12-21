ALTER TABLE advertisements ADD COLUMN is_closed BOOLEAN NOT NULL DEFAULT FALSE;

-- /predict accepts caller-supplied item identifiers even before an ad is registered.
CREATE TABLE item_predictions (
    item_id NUMERIC PRIMARY KEY CHECK (item_id > 0),
    is_verified_seller BOOLEAN NOT NULL,
    has_images BOOLEAN NOT NULL,
    is_violation BOOLEAN NOT NULL
);

CREATE INDEX moderation_results_item_idx ON moderation_results (item_id);
