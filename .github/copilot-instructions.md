# Copilot Instructions

## Project Guidelines
- Avoid loading full EntityMetadata in LanguageServer cache paths; prefer selected-property metadata loads and separate relationship metadata caching keys, following AttributeMetadataCache patterns.
- Background loading of metadata is only acceptable for UI-focused scenarios; query execution paths should use blocking metadata access when relationships are required.