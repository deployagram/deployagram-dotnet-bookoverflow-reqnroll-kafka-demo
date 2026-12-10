Feature: Book suggestions
  BookOverflow suggests a book from ClassicBooks, returns it to the reader, and publishes the suggestion to Kafka.

  Scenario: A reader is given a book, and the suggestion is published
    Given ClassicBooks has the book "Refactoring"
    When a reader asks BookOverflow for a suggestion
    Then the reader is given the book "Refactoring" as JSON
    And the suggestion is published to SuppliedSuggestionsTopic
