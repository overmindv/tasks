package domain

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// CandidateStatus задаёт этап обработки собранной задачи до публикации.
type CandidateStatus string

const (
	CandidateStatusPending  CandidateStatus = "pending"
	CandidateStatusApproved CandidateStatus = "approved"
	CandidateStatusRejected CandidateStatus = "rejected"
)

// TaskCandidate хранит нормализованную задачу и неизменяемую атрибуцию источника.
type TaskCandidate struct {
	ID                uuid.UUID
	Status            CandidateStatus
	Revision          int
	ExternalID        string
	SourceID          string
	SourceName        string
	SourceURL         string
	SourceHash        string
	SourcePublishedAt *time.Time
	RetrievedAt       time.Time
	CollectionJobID   uuid.UUID
	TopicID           *uuid.UUID
	Title             string
	Statement         string
	Difficulty        Difficulty
	Tags              []string
	Examples          []TaskExample
	Constraints       []string
	ProblemListID     *uuid.UUID
	// ProblemListPosition — место кандидата в порядке сбора списка.
	ProblemListPosition *int
	ApprovedTaskID      *uuid.UUID
	ReviewedBy          *uuid.UUID
	ReviewedAt          *time.Time
	RejectionReason     string
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// CandidateImport содержит данные, которые task-hunter передаёт при импорте кандидата.
type CandidateImport struct {
	ExternalID        string
	SourceID          string
	SourceName        string
	SourceURL         string
	SourceHash        string
	SourcePublishedAt *time.Time
	RetrievedAt       time.Time
	CollectionJobID   uuid.UUID
	Title             string
	Statement         string
	Difficulty        Difficulty
	Tags              []string
	Examples          []TaskExample
	Constraints       []string
	ProblemList       *ProblemListImport
	// ProblemListPosition — место задачи в порядке сбора списка.
	// Если не задано, импорт присваивает позицию по порядку batch.
	ProblemListPosition *int
}

// CandidateReview содержит редактируемые администратором поля кандидата.
type CandidateReview struct {
	ExpectedRevision int
	TopicID          *uuid.UUID
	Title            string
	Statement        string
	Difficulty       Difficulty
	Tags             []string
	Examples         []TaskExample
	Constraints      []string
}

// CandidateFilter задаёт административные фильтры очереди.
type CandidateFilter struct {
	Status        *CandidateStatus
	SourceID      string
	Difficulty    *Difficulty
	ProblemListID *uuid.UUID
	Limit         int
	Offset        int
}

// NormalizeCandidateImport очищает импортированные данные до проверки.
func NormalizeCandidateImport(input CandidateImport) CandidateImport {
	input.ExternalID = strings.TrimSpace(input.ExternalID)
	input.SourceID = strings.TrimSpace(input.SourceID)
	input.SourceName = strings.TrimSpace(input.SourceName)
	input.SourceURL = strings.TrimSpace(input.SourceURL)
	input.SourceHash = strings.TrimSpace(input.SourceHash)
	normalized := NormalizeTaskInput(TaskInput{
		Title:       input.Title,
		Statement:   input.Statement,
		TaskType:    TaskTypeProgramming,
		Difficulty:  input.Difficulty,
		Tags:        input.Tags,
		Examples:    input.Examples,
		Constraints: input.Constraints,
	})
	input.Title = normalized.Title
	input.Statement = normalized.Statement
	input.Difficulty = normalized.Difficulty
	input.Tags = normalized.Tags
	input.Examples = normalized.Examples
	input.Constraints = normalized.Constraints
	if input.ProblemList != nil {
		list := NormalizeProblemListImport(*input.ProblemList)
		input.ProblemList = &list
	}

	return input
}

// ValidateCandidateImport проверяет атрибуцию и содержимое кандидата.
func ValidateCandidateImport(input CandidateImport) error {
	if input.ExternalID == "" || input.SourceID == "" || input.SourceURL == "" || input.SourceHash == "" {
		return fmt.Errorf("external_id, source_id, source_url и source_hash обязательны")
	}
	if input.CollectionJobID == uuid.Nil || input.RetrievedAt.IsZero() {
		return fmt.Errorf("collection_job_id и retrieved_at обязательны")
	}
	if input.ProblemList != nil {
		if err := ValidateProblemListImport(*input.ProblemList); err != nil {
			return err
		}
	}
	if input.ProblemListPosition != nil && *input.ProblemListPosition < 0 {
		return fmt.Errorf("problem_list_position не может быть отрицательным")
	}

	// Импорт допускает пустое условие. Редактор должен заполнить его до одобрения.
	return validateTaskInput(TaskInput{
		Title:       input.Title,
		Statement:   input.Statement,
		TaskType:    TaskTypeProgramming,
		Difficulty:  input.Difficulty,
		Tags:        input.Tags,
		Examples:    input.Examples,
		Constraints: input.Constraints,
	}, true)
}

// NormalizeCandidateReview очищает редактируемые поля кандидата.
func NormalizeCandidateReview(input CandidateReview) CandidateReview {
	normalized := NormalizeTaskInput(TaskInput{
		TopicID:     input.TopicID,
		Title:       input.Title,
		Statement:   input.Statement,
		TaskType:    TaskTypeProgramming,
		Difficulty:  input.Difficulty,
		Tags:        input.Tags,
		Examples:    input.Examples,
		Constraints: input.Constraints,
	})
	input.TopicID = normalized.TopicID
	input.Title = normalized.Title
	input.Statement = normalized.Statement
	input.Difficulty = normalized.Difficulty
	input.Tags = normalized.Tags
	input.Examples = normalized.Examples
	input.Constraints = normalized.Constraints

	return input
}

// ValidateCandidateReview проверяет ожидаемый номер ревизии и содержимое после модерации.
func ValidateCandidateReview(input CandidateReview) error {
	if input.ExpectedRevision <= 0 {
		return fmt.Errorf("expected_revision должен быть положительным")
	}

	return ValidateTaskInput(TaskInput{
		TopicID:     input.TopicID,
		Title:       input.Title,
		Statement:   input.Statement,
		TaskType:    TaskTypeProgramming,
		Difficulty:  input.Difficulty,
		Tags:        input.Tags,
		Examples:    input.Examples,
		Constraints: input.Constraints,
	})
}
