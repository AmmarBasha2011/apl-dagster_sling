Last updated: 2026-12-08

# مكتبة dagster_sling للغة APL

مكتبة dagster_sling للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `dagster_sling`.

## التثبيت

```
عمار مكتبة تحميل dagster_sling
```

أو من داخل مشروعك:

```apl
استورد dagster_sling
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `dagster_sling`، فلازم تكون متسطبة:

```
pip install dagster-sling
```

## الكلمات اللي بتضيفها

**59 عنصراً عربياً** (الدوال: 45، الثوابت: 14).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `داجستير_سلينج_اسيت_مزخرف_جلب_ستريمس_فروم_ريبليكاتيون` | `dagster_sling.asset_decorator.get_streams_from_replication` | دالة |
| `داجستير_سلينج_اسيت_مزخرف_جلب_سلينج_اسيت_سبيكس` | `dagster_sling.asset_decorator.get_sling_asset_specs` | دالة |
| `داجستير_سلينج_اسيت_مزخرف_ستريمس_ويث_افتراضي_داجستير_ميتا` | `dagster_sling.asset_decorator.streams_with_default_dagster_meta` | دالة |
| `داجستير_سلينج_اسيت_مزخرف_سلينج_اسيتس` | `dagster_sling.asset_decorator.sling_assets` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_اسيت_سبيك` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_asset_spec` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_اسيت_مفتاح` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_asset_key` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_اوتو_ماتيرياليز_بوليسي` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_auto_materialize_policy` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_تاجس` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_tags` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_جمّع_اسم` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_group_name` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_ديبس_اسيت_مفتاح` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_deps_asset_key` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_ديسكريبتيون` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_description` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_كيندس` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_kinds` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_ميتاداتا` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_metadata` | دالة |
| `داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_سانيتيز_تدفق_اسم` | `dagster_sling.dagster_sling_translator.DagsterSlingTranslator.sanitize_stream_name` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك` | `dagster_sling.resources.SlingResource` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_بريبار_ينفيرونمينت` | `dagster_sling.resources.SlingResource.prepare_environment` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_تدفق_راو_لوجس` | `dagster_sling.resources.SlingResource.stream_raw_logs` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_جلب_رو_عدد_فور_تابل` | `dagster_sling.resources.SlingResource.get_row_count_for_table` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_جلب_كولومن_معلومات_فور_تابل` | `dagster_sling.resources.SlingResource.get_column_info_for_table` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_ريبليكات` | `dagster_sling.resources.SlingResource.replicate` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_شغّل_سلينج_كلي` | `dagster_sling.resources.SlingResource.run_sling_cli` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_ريساورك_موديل_بوست_ينيت` | `dagster_sling.resources.SlingResource.model_post_init` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_كونيكتيون_ريساورك` | `dagster_sling.resources.SlingConnectionResource` | دالة |
| `داجستير_سلينج_ريساورسيس_سلينج_نمط` | `dagster_sling.resources.SlingMode` | دالة |
| `داجستير_سلينج_سلينج_ريبليكاتيون_فاليدات_ريبليكاتيون` | `dagster_sling.sling_replication.validate_replication` | دالة |
| `داجستير_سلينج_سلينج_يفينت_مكرر_سلينج_يفينت_مكرر` | `dagster_sling.sling_event_iterator.SlingEventIterator` | دالة |
| `داجستير_سلينج_سلينج_يفينت_مكرر_سلينج_يفينت_مكرر_فيتش_رو_عدد` | `dagster_sling.sling_event_iterator.SlingEventIterator.fetch_row_count` | دالة |
| `داجستير_سلينج_سلينج_يفينت_مكرر_سلينج_يفينت_مكرر_فيتش_كولومن_ميتاداتا` | `dagster_sling.sling_event_iterator.SlingEventIterator.fetch_column_metadata` | دالة |
| `داجستير_سلينج_سلينج_يفينت_مكرر_فيتش_رو_عدد_ميتاداتا` | `dagster_sling.sling_event_iterator.fetch_row_count_metadata` | دالة |
| `داجستير_سلينج_سلينج_يفينت_مكرر_فيتش_كولومن_ميتاداتا` | `dagster_sling.sling_event_iterator.fetch_column_metadata` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_سكافولدير_سلينج_ريبليكاتيون_كومبونينت_سكافولدير` | `dagster_sling.components.sling_replication_collection.scaffolder.SlingReplicationComponentScaffolder` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_سكافولدير_سلينج_ريبليكاتيون_كومبونينت_سكافولدير_سكافولد` | `dagster_sling.components.sling_replication_collection.scaffolder.SlingReplicationComponentScaffolder.scaffold` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_ريسولف_ريساورك` | `dagster_sling.components.sling_replication_collection.component.resolve_resource` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_ريسولف_كونيكتيونس` | `dagster_sling.components.sling_replication_collection.component.resolve_connections` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_سبيك_موديل` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationSpecModel` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_بويلد_اسيت` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.build_asset` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_بويلد_ديفس` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.build_defs` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_جلب_اسيت_سبيك` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.get_asset_spec` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريساورك` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.sling_resource` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_يكسيكوت` | `dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.execute` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_كومبونينت_ترانسلاتور` | `dagster_sling.components.sling_replication_collection.component.SlingComponentTranslator` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_كومبونينت_ترانسلاتور_جلب_اسيت_سبيك` | `dagster_sling.components.sling_replication_collection.component.SlingComponentTranslator.get_asset_spec` | دالة |
| `داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_كونيكتيون_ريساورك_بروبيرتيس_موديل` | `dagster_sling.components.sling_replication_collection.component.SlingConnectionResourcePropertiesModel` | دالة |
| `داجستير_سلينج_اسيت_مزخرف_ميتاداتا_KEY_ترانسلاتور` | `dagster_sling.asset_decorator.METADATA_KEY_TRANSLATOR` | ثابت |
| `داجستير_سلينج_اسيت_مزخرف_ميتاداتا_KEY_ريبليكاتيون_إعداد` | `dagster_sling.asset_decorator.METADATA_KEY_REPLICATION_CONFIG` | ثابت |
| `داجستير_سلينج_ريساورسيس_سلينج_نمط_FULL_ريفريش` | `dagster_sling.resources.SlingMode.FULL_REFRESH` | ثابت |
| `داجستير_سلينج_ريساورسيس_سلينج_نمط_باكفيل` | `dagster_sling.resources.SlingMode.BACKFILL` | ثابت |
| `داجستير_سلينج_ريساورسيس_سلينج_نمط_ترونكات` | `dagster_sling.resources.SlingMode.TRUNCATE` | ثابت |
| `داجستير_سلينج_ريساورسيس_سلينج_نمط_سنابشوت` | `dagster_sling.resources.SlingMode.SNAPSHOT` | ثابت |
| `داجستير_سلينج_ريساورسيس_سلينج_نمط_ينكريمينتال` | `dagster_sling.resources.SlingMode.INCREMENTAL` | ثابت |
| `داجستير_سلينج_ريساورسيس_سنوفلاك_بارتنير_كونيكتيون_يدينتيفير` | `dagster_sling.resources.SNOWFLAKE_PARTNER_CONNECTION_IDENTIFIER` | ثابت |
| `داجستير_سلينج_ريساورسيس_ميتاداتا_KEY_ترانسلاتور` | `dagster_sling.resources.METADATA_KEY_TRANSLATOR` | ثابت |
| `داجستير_سلينج_ريساورسيس_ميتاداتا_KEY_ريبليكاتيون_إعداد` | `dagster_sling.resources.METADATA_KEY_REPLICATION_CONFIG` | ثابت |
| `داجستير_سلينج_سلينج_يفينت_مكرر_SLING_كولومن_بريفيكس` | `dagster_sling.sling_event_iterator.SLING_COLUMN_PREFIX` | ثابت |
| `داجستير_سلينج_سلينج_يفينت_مكرر_TYPE_تشيكينج` | `dagster_sling.sling_event_iterator.TYPE_CHECKING` | ثابت |
| `داجستير_سلينج_سلينج_يفينت_مكرر_كولومن_NAME_COL` | `dagster_sling.sling_event_iterator.COLUMN_NAME_COL` | ثابت |
| `داجستير_سلينج_سلينج_يفينت_مكرر_كولومن_TYPE_COL` | `dagster_sling.sling_event_iterator.COLUMN_TYPE_COL` | ثابت |
