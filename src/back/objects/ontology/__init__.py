"""Ontology domain: OWL/RDFS/SHACL and industry import."""

from back.objects.ontology.JsonViews import (
    JsonViews,
    get_ontology_classes,
    get_ontology_info,
    get_ontology_properties,
)
from back.objects.ontology.Ontology import IndustryKind, Ontology, QUALITY_CATEGORIES
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.CodeList import CodeList
from back.objects.ontology.CodeListService import CodeListService
from back.objects.ontology.DesignChecks import DesignChecks
from back.objects.ontology.DesignAutofix import DesignAutofix
from back.objects.ontology.Editor import Editor
from back.objects.ontology.Enumeration import Enumeration
from back.objects.ontology.Groups import Groups
from back.objects.ontology.Import import Import
from back.objects.ontology.EntityImport import EntityImport
from back.objects.ontology.ImportResult import ImportResult
from back.objects.ontology.IriAlignment import IriAlignment
from back.objects.ontology.Owl import Owl
from back.objects.ontology.Rules import Rules
from back.objects.ontology.ReferenceClass import ReferenceClass
from back.objects.ontology.VocabularyCatalogService import VocabularyCatalogService
from back.objects.ontology.VocabularyImport import VocabularyImport
from back.objects.ontology.VocabularyStore import VocabularyStore
from back.objects.ontology.generate.GenerateDraft import (
    GenerateDraft,
    GenerateEntity,
    compute_source_fingerprint,
)
from back.objects.ontology.generate.GenerateDraftStore import GenerateDraftStore
from back.objects.ontology.generate.DraftRevisionConflict import DraftRevisionConflict
from back.objects.ontology.generate.DraftStaleError import DraftStaleError
from back.objects.ontology.generate.DraftValidationError import DraftValidationError
from back.objects.ontology.generate import GenerateWorkflow

__all__ = [
    "IndustryKind",
    "Ontology",
    "ClassModel",
    "CodeList",
    "CodeListService",
    "DesignChecks",
    "DesignAutofix",
    "Editor",
    "Enumeration",
    "Groups",
    "Import",
    "EntityImport",
    "ReferenceClass",
    "VocabularyCatalogService",
    "VocabularyImport",
    "VocabularyStore",
    "ImportResult",
    "IriAlignment",
    "JsonViews",
    "Owl",
    "Rules",
    "QUALITY_CATEGORIES",
    "DraftRevisionConflict",
    "DraftStaleError",
    "DraftValidationError",
    "GenerateDraft",
    "GenerateDraftStore",
    "GenerateEntity",
    "GenerateWorkflow",
    "compute_source_fingerprint",
    "get_ontology_classes",
    "get_ontology_info",
    "get_ontology_properties",
]
