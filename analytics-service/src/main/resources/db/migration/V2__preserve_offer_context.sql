-- Защита legacy-контракта до любых изменений. Поддерживаются только известные варианты V1.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

DO $preflight$
DECLARE
    schema_name text := current_schema();
    products_oid oid;
    history_oid oid;
    product_id smallint;
    external_id smallint;
    history_id smallint;
    history_product smallint;
    entry record;
    sequence_name text;
    sequence_oid oid;
    sequence_value bigint;
    sequence_called boolean;
    greatest_id bigint;
BEGIN
    products_oid := to_regclass(format('%I.products', schema_name));
    history_oid := to_regclass(format('%I.price_history', schema_name));
    IF products_oid IS NULL OR history_oid IS NULL THEN
        RAISE EXCEPTION 'BUG-04 preflight: required legacy tables are missing';
    END IF;

    -- Writers должны быть остановлены; блокировка также исключает drift между проверкой и V2.
    EXECUTE format('LOCK TABLE %I.products, %I.price_history IN ACCESS EXCLUSIVE MODE', schema_name, schema_name);

    IF EXISTS (
        SELECT FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
        WHERE n.nspname=schema_name AND t.relkind IN ('r','p','v','m','f')
          AND t.relname NOT IN ('products','price_history','flyway_schema_history')
    ) OR EXISTS (
        SELECT FROM pg_class WHERE oid IN (products_oid,history_oid)
          AND (relkind <> 'r' OR relispartition OR relrowsecurity OR relforcerowsecurity OR relhasrules)
    ) OR EXISTS (
        SELECT FROM pg_inherits WHERE inhrelid IN (products_oid,history_oid) OR inhparent IN (products_oid,history_oid)
    ) THEN
        RAISE EXCEPTION 'BUG-04 preflight: unsupported tables, views, policies or inheritance';
    END IF;

    IF EXISTS (
        WITH expected(table_name,column_name,type_name,not_null,identity_kind) AS (VALUES
            ('products','id','bigint',true,'d'),
            ('products','external_id','character varying(255)',true,''),
            ('products','title','character varying(255)',true,''),
            ('products','current_price','numeric(10,2)',true,''),
            ('products','url','character varying(512)',false,''),
            ('products','updated_at','timestamp(6) without time zone',true,''),
            ('price_history','id','bigint',true,'d'),
            ('price_history','product_id','bigint',true,''),
            ('price_history','price','numeric(10,2)',true,''),
            ('price_history','checked_at','timestamp(6) without time zone',true,'')
        ), actual AS (
            SELECT t.relname::text table_name,a.attname::text column_name,
                   format_type(a.atttypid,a.atttypmod) type_name,a.attnotnull not_null,
                   a.attidentity::text identity_kind,a.attgenerated,a.attinhcount,
                   a.attcollation,ty.typcollation,a.atthasdef
            FROM pg_attribute a JOIN pg_class t ON t.oid=a.attrelid
            JOIN pg_type ty ON ty.oid=a.atttypid
            WHERE a.attrelid IN (products_oid,history_oid) AND a.attnum>0 AND NOT a.attisdropped
        )
        SELECT FROM expected e FULL JOIN actual a USING(table_name,column_name)
        WHERE e.column_name IS NULL OR a.column_name IS NULL
           OR e.type_name <> a.type_name OR e.not_null <> a.not_null OR e.identity_kind <> a.identity_kind
           OR a.attgenerated <> '' OR a.attinhcount <> 0 OR a.attcollation <> a.typcollation OR a.atthasdef
    ) THEN
        RAISE EXCEPTION 'BUG-04 preflight: legacy columns differ from V1';
    END IF;

    SELECT attnum INTO product_id FROM pg_attribute WHERE attrelid=products_oid AND attname='id';
    SELECT attnum INTO external_id FROM pg_attribute WHERE attrelid=products_oid AND attname='external_id';
    SELECT attnum INTO history_id FROM pg_attribute WHERE attrelid=history_oid AND attname='id';
    SELECT attnum INTO history_product FROM pg_attribute WHERE attrelid=history_oid AND attname='product_id';

    IF (SELECT count(*) FROM pg_constraint WHERE conrelid=products_oid AND contype='p' AND conkey=ARRAY[product_id]) <> 1
       OR (SELECT count(*) FROM pg_constraint WHERE conrelid=history_oid AND contype='p' AND conkey=ARRAY[history_id]) <> 1
       OR (SELECT count(*) FROM pg_constraint WHERE conrelid=history_oid AND contype='f'
           AND conkey=ARRAY[history_product] AND confrelid=products_oid AND confkey=ARRAY[product_id]) <> 1
       OR EXISTS (
           SELECT FROM pg_constraint c WHERE c.conrelid IN (products_oid,history_oid)
           AND (NOT c.convalidated OR c.condeferrable OR c.condeferred OR NOT (
               (c.contype='p' AND ((c.conrelid=products_oid AND c.conkey=ARRAY[product_id])
                                OR (c.conrelid=history_oid AND c.conkey=ARRAY[history_id])))
               OR (c.contype='u' AND c.conrelid=products_oid AND c.conkey=ARRAY[external_id])
               OR (c.contype='f' AND c.conrelid=history_oid AND c.conkey=ARRAY[history_product]
                   AND c.confrelid=products_oid AND c.confkey=ARRAY[product_id]
                   AND c.confupdtype='a' AND c.confdeltype='a' AND c.confmatchtype='s')
           ))
       ) THEN
        RAISE EXCEPTION 'BUG-04 preflight: unsupported primary, foreign, unique or check constraint';
    END IF;

    -- Входящие ссылки проверяются независимо от schema источника; не удаляем их неявно.
    IF EXISTS (
        SELECT FROM pg_constraint c WHERE c.contype='f' AND c.confrelid IN (products_oid,history_oid)
        AND NOT (c.conrelid=history_oid AND c.confrelid=products_oid
                 AND c.conkey=ARRAY[history_product] AND c.confkey=ARRAY[product_id])
    ) OR EXISTS (
        SELECT FROM pg_trigger WHERE tgrelid IN (products_oid,history_oid) AND NOT tgisinternal
    ) OR EXISTS (
        SELECT FROM pg_policy WHERE polrelid IN (products_oid,history_oid)
    ) THEN
        RAISE EXCEPTION 'BUG-04 preflight: unknown incoming foreign key, trigger or policy';
    END IF;

    IF EXISTS (
        SELECT FROM pg_index i JOIN pg_class idx ON idx.oid=i.indexrelid
        JOIN pg_am am ON am.oid=idx.relam
        JOIN pg_opclass op ON op.oid=i.indclass[0]
        LEFT JOIN pg_attribute key_column ON key_column.attrelid=i.indrelid AND key_column.attnum=i.indkey[0]
        WHERE i.indrelid IN (products_oid,history_oid) AND (
            NOT i.indisvalid OR NOT i.indisready OR NOT i.indislive OR NOT i.indimmediate
            OR i.indisreplident OR i.indisexclusion OR i.indisclustered
            OR i.indexprs IS NOT NULL OR i.indpred IS NOT NULL OR i.indnkeyatts<>1 OR i.indnatts<>1
            OR am.amname<>'btree' OR NOT op.opcdefault OR i.indoption[0]<>0
            OR i.indcollation[0] IS DISTINCT FROM key_column.attcollation
            OR NOT (
                (i.indrelid=products_oid AND i.indisprimary AND i.indkey[0]=product_id)
                OR (i.indrelid=products_oid AND i.indisunique AND NOT i.indisprimary AND i.indkey[0]=external_id)
                OR (i.indrelid=history_oid AND i.indisprimary AND i.indkey[0]=history_id)
                OR (i.indrelid=history_oid AND NOT i.indisunique AND i.indkey[0]=history_product)
            )
        )
    ) OR NOT EXISTS (
        SELECT FROM pg_index WHERE indrelid=products_oid AND indisunique AND NOT indisprimary AND indkey[0]=external_id
    ) OR NOT EXISTS (
        SELECT FROM pg_index WHERE indrelid=history_oid AND NOT indisunique AND indkey[0]=history_product
    ) THEN
        RAISE EXCEPTION 'BUG-04 preflight: unsupported or missing legacy index';
    END IF;

    -- Views и другие normal dependencies на таблицы/колонки не входят в известный контракт V1.
    IF EXISTS (
        SELECT FROM pg_depend d WHERE d.refclassid='pg_class'::regclass
          AND d.refobjid IN (products_oid,history_oid) AND d.deptype='n'
          AND NOT (d.classid='pg_constraint'::regclass AND EXISTS (
              SELECT FROM pg_constraint c WHERE c.oid=d.objid AND c.conrelid IN (products_oid,history_oid)))
          AND NOT (d.classid='pg_class'::regclass AND EXISTS (
              SELECT FROM pg_index i WHERE i.indexrelid=d.objid AND i.indrelid IN (products_oid,history_oid)))
    ) THEN
        RAISE EXCEPTION 'BUG-04 preflight: unknown table or column dependency';
    END IF;

    FOR entry IN SELECT products_oid table_oid,'products' table_name UNION ALL SELECT history_oid,'price_history'
    LOOP
        sequence_name := pg_get_serial_sequence(format('%I.%I',schema_name,entry.table_name),'id');
        sequence_oid := to_regclass(sequence_name);
        IF sequence_oid IS NULL OR NOT EXISTS (
            SELECT FROM pg_sequence WHERE seqrelid=sequence_oid AND seqtypid='bigint'::regtype
              AND seqincrement=1 AND NOT seqcycle
        ) THEN
            RAISE EXCEPTION 'BUG-04 preflight: unsupported identity sequence';
        END IF;
        EXECUTE format('SELECT last_value,is_called FROM %s',sequence_oid::regclass) INTO sequence_value,sequence_called;
        EXECUTE format('SELECT max(id) FROM %I.%I',schema_name,entry.table_name) INTO greatest_id;
        IF greatest_id IS NOT NULL AND (sequence_value<greatest_id OR (NOT sequence_called AND sequence_value=greatest_id)) THEN
            RAISE EXCEPTION 'BUG-04 preflight: identity sequence is behind stored IDs';
        END IF;
    END LOOP;
END
$preflight$;

ALTER TABLE products
    ADD COLUMN country_code varchar(2),
    ADD COLUMN current_currency varchar(3),
    ADD COLUMN current_is_free boolean,
    ADD COLUMN currency_sequence bigint;
ALTER TABLE price_history
    ADD COLUMN currency varchar(3),
    ADD COLUMN is_free boolean,
    ADD COLUMN currency_sequence bigint;

-- Новые колонки заполняются отдельно: прежние суммы, времена и связи не переписываются.
UPDATE products SET country_code='ru', current_currency='RUB', current_is_free=NULL, currency_sequence=1;
UPDATE price_history SET currency='RUB', is_free=NULL, currency_sequence=1;

ALTER TABLE products
    ALTER COLUMN country_code SET NOT NULL,
    ALTER COLUMN currency_sequence SET NOT NULL,
    ADD CONSTRAINT ck_products_country CHECK (country_code ~ '^[a-z]{2}$'),
    ADD CONSTRAINT ck_products_currency CHECK (current_currency IS NULL OR current_currency ~ '^[A-Z]{3}$'),
    ADD CONSTRAINT ck_products_paid_currency CHECK (current_is_free IS DISTINCT FROM FALSE OR current_currency IS NOT NULL),
    ADD CONSTRAINT ck_products_free_price CHECK (current_is_free IS DISTINCT FROM TRUE OR current_price=0),
    ADD CONSTRAINT ck_products_currency_sequence CHECK (currency_sequence>=1),
    ADD CONSTRAINT uq_products_external_id_country_code UNIQUE (external_id,country_code);
ALTER TABLE price_history
    ALTER COLUMN currency_sequence SET NOT NULL,
    ADD CONSTRAINT ck_price_history_currency CHECK (currency IS NULL OR currency ~ '^[A-Z]{3}$'),
    ADD CONSTRAINT ck_price_history_paid_currency CHECK (is_free IS DISTINCT FROM FALSE OR currency IS NOT NULL),
    ADD CONSTRAINT ck_price_history_free_price CHECK (is_free IS DISTINCT FROM TRUE OR price=0),
    ADD CONSTRAINT ck_price_history_currency_sequence CHECK (currency_sequence>=1);

-- Составная уникальность уже создана. Оба вида global unique обнаруживаются через catalog metadata.
DO $replace_unique$
DECLARE
    products_oid oid := 'products'::regclass;
    external_id smallint;
    entry record;
BEGIN
    SELECT attnum INTO external_id FROM pg_attribute WHERE attrelid=products_oid AND attname='external_id';
    FOR entry IN SELECT conname FROM pg_constraint
        WHERE conrelid=products_oid AND contype='u' AND conkey=ARRAY[external_id]
    LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I',products_oid::regclass,entry.conname);
    END LOOP;
    FOR entry IN
        SELECT i.indexrelid FROM pg_index i
        WHERE i.indrelid=products_oid AND i.indisunique AND NOT i.indisprimary
          AND i.indnkeyatts=1 AND i.indkey[0]=external_id AND i.indexprs IS NULL AND i.indpred IS NULL
          AND NOT EXISTS (SELECT FROM pg_constraint c WHERE c.conindid=i.indexrelid)
    LOOP
        EXECUTE format('DROP INDEX %s',entry.indexrelid::regclass);
    END LOOP;
    IF EXISTS (
        SELECT FROM pg_index WHERE indrelid=products_oid AND indisunique
          AND indnkeyatts=1 AND indkey[0]=external_id
    ) THEN
        RAISE EXCEPTION 'BUG-04: global external_id uniqueness remains';
    END IF;
END
$replace_unique$;
