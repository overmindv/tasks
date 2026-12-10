package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestValidateCandidateImport проверяет обязательную ссылку на источник задачи.
func TestValidateCandidateImport(t *testing.T) {
	t.Parallel()
	input := NormalizeCandidateImport(CandidateImport{
		ExternalID:      "4/A",
		SourceID:        "codeforces",
		SourceURL:       "https://codeforces.com/problemset/problem/4/A",
		SourceHash:      "hash",
		RetrievedAt:     time.Now().UTC(),
		CollectionJobID: uuid.New(),
		Title:           "Watermelon",
		Statement:       "Определите, можно ли разделить арбуз.",
		Difficulty:      DifficultyEasy,
	})
	if err := ValidateCandidateImport(input); err != nil {
		t.Fatalf("valid candidate rejected: %v", err)
	}
	input.SourceURL = ""
	if err := ValidateCandidateImport(input); err == nil {
		t.Fatal("expected immutable provenance validation error")
	}
}

func TestValidateCandidateReview(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		expectedRevision int
		wantErr          bool
	}{
		{
			name:             "explicit revision",
			expectedRevision: 1,
		},
		{
			name:    "missing revision",
			wantErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateCandidateReview(CandidateReview{
				ExpectedRevision: test.expectedRevision,
				Title:            "Задача",
				Statement:        "Полное условие задачи.",
				Difficulty:       DifficultyEasy,
			})
			if (err != nil) != test.wantErr {
				t.Fatalf("ValidateCandidateReview() error = %v, want error: %v", err, test.wantErr)
			}
		})
	}
}
