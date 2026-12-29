"""Hand-written stand-ins for the official SKOS, DCTERMS and PROV-O files (#287).

The official files are not redistributed, in tests either. These declare a few of the
same IRIs with the same constructs (definitions instead of comments, union domains,
``dcam:rangeIncludes``...); every label and text is ours.
"""

SKOS_TTL = """
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
skos:Concept a owl:Class ; rdfs:label "Concept"@en ; skos:definition "Test: a concept."@en .
skos:ConceptScheme a owl:Class ; rdfs:label "Concept Scheme"@en ; skos:definition "Test: a scheme."@en .
skos:Collection a owl:Class ; rdfs:label "Collection"@en ; skos:definition "Test: a collection."@en .
skos:OrderedCollection a owl:Class ; rdfs:label "Ordered Collection"@en ;
    rdfs:subClassOf skos:Collection ; skos:definition "Test: an ordered collection."@en .
skos:broader a owl:ObjectProperty ; rdfs:label "has broader"@en ; rdfs:comment "Test: comment wins."@en ;
    skos:definition "Test: not used."@en .
skos:narrower a owl:ObjectProperty ; rdfs:label "has narrower"@en ; skos:definition "Test: narrower."@en .
skos:inScheme a owl:ObjectProperty ; rdfs:label "is in scheme"@en ; rdfs:range skos:ConceptScheme ;
    skos:definition "Test: in scheme."@en .
skos:notation a owl:DatatypeProperty ; rdfs:label "notation"@en ; skos:definition "Test: notation."@en .
"""

DCTERMS_TTL = """
@prefix dcam: <http://purl.org/dc/dcam/> .
@prefix dcterms: <http://purl.org/dc/terms/> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
dcterms:Agent a rdfs:Class ; rdfs:label "Agent"@en ; rdfs:comment "Test: an agent."@en .
dcterms:LicenseDocument a rdfs:Class ; rdfs:label "License Document"@en ; rdfs:comment "Test: a licence."@en .
dcterms:W3CDTF a rdfs:Datatype ; rdfs:label "W3C-DTF"@en ; rdfs:comment "Test: a date format."@en .
dcterms:creator a rdf:Property ; rdfs:label "Creator"@en ; rdfs:comment "Test: who made it."@en ;
    dcam:rangeIncludes dcterms:Agent .
dcterms:title a rdf:Property ; rdfs:label "Title"@en ; rdfs:comment "Test: a title."@en ; rdfs:range rdfs:Literal .
dcterms:relation a rdf:Property ; rdfs:label "Relation"@en ; rdfs:comment "Test: a relation."@en .
"""

PROVO_TTL = """
@prefix owl: <http://www.w3.org/2002/07/owl#> .
@prefix prov: <http://www.w3.org/ns/prov#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .
owl:Thing a owl:Class .
prov:Entity a owl:Class ; rdfs:label "Entity" ; prov:definition "Test: an entity."@en .
prov:Activity a owl:Class ; rdfs:label "Activity" ; prov:definition "Test: an activity."@en .
prov:Agent a owl:Class ; rdfs:label "Agent" ; prov:definition "Test: an agent."@en .
prov:Location a owl:Class ; rdfs:label "Location" ; prov:definition "Test: a location."@en .
prov:Generation a owl:Class ; rdfs:label "Generation" ; prov:definition "Test: a generation."@en .
prov:wasGeneratedBy a owl:ObjectProperty ; rdfs:label "wasGeneratedBy" ;
    rdfs:domain prov:Entity ; rdfs:range prov:Activity ; prov:qualifiedForm prov:Generation .
prov:generated a owl:ObjectProperty ; rdfs:label "generated" ; prov:sharesDefinitionWith prov:Generation .
prov:wasInformedBy a owl:ObjectProperty ; rdfs:label "wasInformedBy" ;
    rdfs:domain prov:Activity ; rdfs:range prov:Activity ; prov:editorsDefinition "Test: informed."@en .
prov:atLocation a owl:ObjectProperty ; rdfs:label "atLocation" ; rdfs:comment "Test: located."@en ;
    rdfs:domain [ a owl:Class ; owl:unionOf (prov:Activity prov:Agent prov:Entity) ] ;
    rdfs:range prov:Location .
prov:startedAtTime a owl:DatatypeProperty ; rdfs:label "startedAtTime" ; rdfs:comment "Test: start."@en ;
    rdfs:domain prov:Activity ; rdfs:range xsd:dateTime .
"""

VOCABULARY_FILES = {"skos": SKOS_TTL, "dcterms": DCTERMS_TTL, "provo": PROVO_TTL}
