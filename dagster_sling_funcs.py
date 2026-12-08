"""مولّد تلقائياً — مكتبة dagster_sling لـ APL.

مكتبة dagster_sling للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dagster_sling، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DAGSTER_SLING_FUNCS = {
    "داجستير_سلينج_اسيت_مزخرف_جلب_ستريمس_فروم_ريبليكاتيون": "dagster_sling.asset_decorator.get_streams_from_replication",
    "داجستير_سلينج_اسيت_مزخرف_جلب_سلينج_اسيت_سبيكس": "dagster_sling.asset_decorator.get_sling_asset_specs",
    "داجستير_سلينج_اسيت_مزخرف_ستريمس_ويث_افتراضي_داجستير_ميتا": "dagster_sling.asset_decorator.streams_with_default_dagster_meta",
    "داجستير_سلينج_اسيت_مزخرف_سلينج_اسيتس": "dagster_sling.asset_decorator.sling_assets",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_اسيت_سبيك": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_asset_spec",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_اسيت_مفتاح": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_asset_key",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_اوتو_ماتيرياليز_بوليسي": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_auto_materialize_policy",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_تاجس": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_tags",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_جمّع_اسم": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_group_name",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_ديبس_اسيت_مفتاح": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_deps_asset_key",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_ديسكريبتيون": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_description",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_كيندس": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_kinds",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_جلب_ميتاداتا": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.get_metadata",
    "داجستير_سلينج_داجستير_سلينج_ترانسلاتور_داجستير_سلينج_ترانسلاتور_سانيتيز_تدفق_اسم": "dagster_sling.dagster_sling_translator.DagsterSlingTranslator.sanitize_stream_name",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك": "dagster_sling.resources.SlingResource",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_بريبار_ينفيرونمينت": "dagster_sling.resources.SlingResource.prepare_environment",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_تدفق_راو_لوجس": "dagster_sling.resources.SlingResource.stream_raw_logs",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_جلب_رو_عدد_فور_تابل": "dagster_sling.resources.SlingResource.get_row_count_for_table",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_جلب_كولومن_معلومات_فور_تابل": "dagster_sling.resources.SlingResource.get_column_info_for_table",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_ريبليكات": "dagster_sling.resources.SlingResource.replicate",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_شغّل_سلينج_كلي": "dagster_sling.resources.SlingResource.run_sling_cli",
    "داجستير_سلينج_ريساورسيس_سلينج_ريساورك_موديل_بوست_ينيت": "dagster_sling.resources.SlingResource.model_post_init",
    "داجستير_سلينج_ريساورسيس_سلينج_كونيكتيون_ريساورك": "dagster_sling.resources.SlingConnectionResource",
    "داجستير_سلينج_ريساورسيس_سلينج_نمط": "dagster_sling.resources.SlingMode",
    "داجستير_سلينج_سلينج_ريبليكاتيون_فاليدات_ريبليكاتيون": "dagster_sling.sling_replication.validate_replication",
    "داجستير_سلينج_سلينج_يفينت_مكرر_سلينج_يفينت_مكرر": "dagster_sling.sling_event_iterator.SlingEventIterator",
    "داجستير_سلينج_سلينج_يفينت_مكرر_سلينج_يفينت_مكرر_فيتش_رو_عدد": "dagster_sling.sling_event_iterator.SlingEventIterator.fetch_row_count",
    "داجستير_سلينج_سلينج_يفينت_مكرر_سلينج_يفينت_مكرر_فيتش_كولومن_ميتاداتا": "dagster_sling.sling_event_iterator.SlingEventIterator.fetch_column_metadata",
    "داجستير_سلينج_سلينج_يفينت_مكرر_فيتش_رو_عدد_ميتاداتا": "dagster_sling.sling_event_iterator.fetch_row_count_metadata",
    "داجستير_سلينج_سلينج_يفينت_مكرر_فيتش_كولومن_ميتاداتا": "dagster_sling.sling_event_iterator.fetch_column_metadata",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_سكافولدير_سلينج_ريبليكاتيون_كومبونينت_سكافولدير": "dagster_sling.components.sling_replication_collection.scaffolder.SlingReplicationComponentScaffolder",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_سكافولدير_سلينج_ريبليكاتيون_كومبونينت_سكافولدير_سكافولد": "dagster_sling.components.sling_replication_collection.scaffolder.SlingReplicationComponentScaffolder.scaffold",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_ريسولف_ريساورك": "dagster_sling.components.sling_replication_collection.component.resolve_resource",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_ريسولف_كونيكتيونس": "dagster_sling.components.sling_replication_collection.component.resolve_connections",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_سبيك_موديل": "dagster_sling.components.sling_replication_collection.component.SlingReplicationSpecModel",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت": "dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_بويلد_اسيت": "dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.build_asset",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_بويلد_ديفس": "dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.build_defs",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_جلب_اسيت_سبيك": "dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.get_asset_spec",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريساورك": "dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.sling_resource",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_يكسيكوت": "dagster_sling.components.sling_replication_collection.component.SlingReplicationCollectionComponent.execute",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_كومبونينت_ترانسلاتور": "dagster_sling.components.sling_replication_collection.component.SlingComponentTranslator",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_كومبونينت_ترانسلاتور_جلب_اسيت_سبيك": "dagster_sling.components.sling_replication_collection.component.SlingComponentTranslator.get_asset_spec",
    "داجستير_سلينج_كومبونينتس_سلينج_ريبليكاتيون_كوليكتيون_كومبونينت_سلينج_كونيكتيون_ريساورك_بروبيرتيس_موديل": "dagster_sling.components.sling_replication_collection.component.SlingConnectionResourcePropertiesModel",
}

DAGSTER_SLING_CONSTS = {
    "داجستير_سلينج_اسيت_مزخرف_ميتاداتا_KEY_ترانسلاتور": "dagster_sling.asset_decorator.METADATA_KEY_TRANSLATOR",
    "داجستير_سلينج_اسيت_مزخرف_ميتاداتا_KEY_ريبليكاتيون_إعداد": "dagster_sling.asset_decorator.METADATA_KEY_REPLICATION_CONFIG",
    "داجستير_سلينج_ريساورسيس_سلينج_نمط_FULL_ريفريش": "dagster_sling.resources.SlingMode.FULL_REFRESH",
    "داجستير_سلينج_ريساورسيس_سلينج_نمط_باكفيل": "dagster_sling.resources.SlingMode.BACKFILL",
    "داجستير_سلينج_ريساورسيس_سلينج_نمط_ترونكات": "dagster_sling.resources.SlingMode.TRUNCATE",
    "داجستير_سلينج_ريساورسيس_سلينج_نمط_سنابشوت": "dagster_sling.resources.SlingMode.SNAPSHOT",
    "داجستير_سلينج_ريساورسيس_سلينج_نمط_ينكريمينتال": "dagster_sling.resources.SlingMode.INCREMENTAL",
    "داجستير_سلينج_ريساورسيس_سنوفلاك_بارتنير_كونيكتيون_يدينتيفير": "dagster_sling.resources.SNOWFLAKE_PARTNER_CONNECTION_IDENTIFIER",
    "داجستير_سلينج_ريساورسيس_ميتاداتا_KEY_ترانسلاتور": "dagster_sling.resources.METADATA_KEY_TRANSLATOR",
    "داجستير_سلينج_ريساورسيس_ميتاداتا_KEY_ريبليكاتيون_إعداد": "dagster_sling.resources.METADATA_KEY_REPLICATION_CONFIG",
    "داجستير_سلينج_سلينج_يفينت_مكرر_SLING_كولومن_بريفيكس": "dagster_sling.sling_event_iterator.SLING_COLUMN_PREFIX",
    "داجستير_سلينج_سلينج_يفينت_مكرر_TYPE_تشيكينج": "dagster_sling.sling_event_iterator.TYPE_CHECKING",
    "داجستير_سلينج_سلينج_يفينت_مكرر_كولومن_NAME_COL": "dagster_sling.sling_event_iterator.COLUMN_NAME_COL",
    "داجستير_سلينج_سلينج_يفينت_مكرر_كولومن_TYPE_COL": "dagster_sling.sling_event_iterator.COLUMN_TYPE_COL",
}

IMPORT_MODULES = ['dagster_sling', 'dagster_sling.asset_decorator', 'dagster_sling.components.sling_replication_collection.component', 'dagster_sling.components.sling_replication_collection.scaffolder', 'dagster_sling.dagster_sling_translator', 'dagster_sling.resources', 'dagster_sling.sling_event_iterator', 'dagster_sling.sling_replication']
IMPORT_CHECK = r"(?<![\w.])(?:dagster_sling)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DAGSTER_SLING_HELP = [
    "# dagster_sling - مكتبة dagster_sling للغة APL",
]

_DAGSTER_SLING_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dagster_sling_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DAGSTER_SLING_CONSTS:
        return DAGSTER_SLING_CONSTS[word]
    if word in DAGSTER_SLING_FUNCS:
        return DAGSTER_SLING_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DAGSTER_SLING_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DAGSTER_SLING_TOKEN.sub(_dagster_sling_replace, text)
