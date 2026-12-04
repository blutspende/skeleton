package skeleton

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/blutspende/bloodlab-common/db"
	"github.com/blutspende/bloodlab-common/instrumentenum"
	"github.com/blutspende/bloodlab-common/timezone"
	utils2 "github.com/blutspende/bloodlab-common/utils"
	"github.com/blutspende/skeleton/utils"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
)

func TestCreateAnalysisRequests(t *testing.T) {
	defer Recover(t)

	mockManager := &mockManager{}
	analysisRequests := []AnalysisRequest{
		{WorkItemID: uuid.MustParse("6cdc3aa0-a024-4c51-8d24-8aa12d489f41")},
		{WorkItemID: uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729")},
	}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, mockManager)
	err := analysisService.CreateAnalysisRequests(context.TODO(), analysisRequests)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(mockManager.AnalysisRequestsSentForProcessing))
	assert.Equal(t, uuid.MustParse("6cdc3aa0-a024-4c51-8d24-8aa12d489f41"), mockManager.AnalysisRequestsSentForProcessing[0].WorkItemID)
	assert.Equal(t, uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"), mockManager.AnalysisRequestsSentForProcessing[1].WorkItemID)
}

func TestCreateAnalysisRequestDuplicates(t *testing.T) {
	defer Recover(t)

	mockManager := &mockManager{}
	analysisRequests := []AnalysisRequest{
		{ID: uuid.MustParse("5e095a05-ede9-4fa4-aa6d-05d8514aa3b6"), WorkItemID: uuid.MustParse("6cdc3aa0-a024-4c51-8d24-8aa12d489f41")},
		{ID: uuid.MustParse("07831faf-69f9-4c32-b994-603bd774a516"), WorkItemID: uuid.MustParse("6cdc3aa0-a024-4c51-8d24-8aa12d489f41")},
		{ID: uuid.MustParse("66c96c9b-cf3a-4916-adbe-3ae0db005391"), WorkItemID: uuid.MustParse("88b87019-ddcc-4d4b-bc04-9e213680e0db")},
		{ID: uuid.MustParse("83a80ca2-54e9-4833-8cd1-e8bb5202b33e"), WorkItemID: uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06")},
	}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, mockManager)
	err := analysisService.CreateAnalysisRequests(context.TODO(), analysisRequests)
	assert.Nil(t, err)
	assert.Equal(t, 3, len(mockManager.AnalysisRequestsSentForProcessing))
	assert.Equal(t, uuid.MustParse("6cdc3aa0-a024-4c51-8d24-8aa12d489f41"), mockManager.AnalysisRequestsSentForProcessing[0].WorkItemID)
	assert.Equal(t, uuid.MustParse("5e095a05-ede9-4fa4-aa6d-05d8514aa3b6"), mockManager.AnalysisRequestsSentForProcessing[0].ID)

	assert.Equal(t, uuid.MustParse("88b87019-ddcc-4d4b-bc04-9e213680e0db"), mockManager.AnalysisRequestsSentForProcessing[1].WorkItemID)
	assert.Equal(t, uuid.MustParse("66c96c9b-cf3a-4916-adbe-3ae0db005391"), mockManager.AnalysisRequestsSentForProcessing[1].ID)

	assert.Equal(t, uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"), mockManager.AnalysisRequestsSentForProcessing[2].WorkItemID)
	assert.Equal(t, uuid.MustParse("83a80ca2-54e9-4833-8cd1-e8bb5202b33e"), mockManager.AnalysisRequestsSentForProcessing[2].ID)
}

func TestCreateAnalysisResultStatusAndControlResultValid(t *testing.T) {
	defer Recover(t)

	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(true, nil)

	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)
	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, nil, true)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(result.AnalyteMapping.ExpectedControlResults))
	assert.True(t, result.Reagents[0].ControlResults[0].IsValid)
	assert.True(t, result.Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, Final, result.Status)
}

func TestCreateAnalysisResultStatusAndControlResultNotAllControlAvailable(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample2",
		Operator:       NotEquals,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}
	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(true, &expectedControlResult)
	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)

	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, nil, true)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(result.AnalyteMapping.ExpectedControlResults))
	assert.Equal(t, 1, len(result.Reagents[0].ControlResults))
	assert.True(t, result.Reagents[0].ControlResults[0].IsValid)
	assert.True(t, result.Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	//Expected 2 sample codes, only got control for one
	assert.Equal(t, Preliminary, result.Status)
}

func TestCreateAnalysisResultStatusAndControlResultIncludingCommonControlResults(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample2",
		Operator:       NotEquals,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(true, &expectedControlResult)
	commonControlResult := setupControlResultForValidation(analysisResult.AnalyteMapping, analysisResult.Instrument.ID)
	commonControlResult.SampleCode = "Sample2"

	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)
	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, []ControlResult{commonControlResult}, true)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(result.AnalyteMapping.ExpectedControlResults))
	//Expected 2 sample codes, the second one is passed in as a common
	assert.Equal(t, Final, result.Status)
}

func TestCreateAnalysisResultStatusAndControlResultNotValid(t *testing.T) {
	defer Recover(t)

	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(true, nil)
	analysisResult.Reagents[0].ControlResults[0].Result = "37.5"

	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)
	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, nil, true)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(result.AnalyteMapping.ExpectedControlResults))
	assert.False(t, result.Reagents[0].ControlResults[0].IsValid)
	assert.True(t, result.Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, Final, result.Status)
}

func TestCreateAnalysisResultStatusAndControlResultNotMatchingSampleCodes(t *testing.T) {
	defer Recover(t)

	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(true, nil)
	analysisResult.Reagents[0].ControlResults[0].SampleCode = "sample2"
	analysisResult.Reagents[0].ControlResults[0].AnalyteMapping = AnalyteMapping{}

	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)
	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, nil, true)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(result.AnalyteMapping.ExpectedControlResults))
	assert.False(t, result.Reagents[0].ControlResults[0].IsValid)
	assert.False(t, result.Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, Preliminary, result.Status)
}

func TestCreateAnalysisResultStatusAndControlResultNotRequiringExpectedControlResult(t *testing.T) {
	defer Recover(t)

	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(false, nil)
	analysisResult.AnalyteMapping.ControlResultRequired = false

	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)
	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, nil, true)
	assert.Nil(t, err)
	assert.Equal(t, 0, len(result.AnalyteMapping.ExpectedControlResults))
	assert.False(t, result.Reagents[0].ControlResults[0].IsValid)
	assert.False(t, result.Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, Final, result.Status)
}

func TestCreateAnalysisResultStatusAndControlResultWithoutExpectedControlResult(t *testing.T) {
	defer Recover(t)

	analysisResult, instrumentRepositoryMock := setupTestDataForAnalysisResultStatusAndControlResultValidCheck(false, nil)

	mockManager := &mockManager{}
	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock, nil, nil, mockManager)
	result, err := analysisService.SetAnalysisResultStatusBasedOnControlResults(context.TODO(), analysisResult, nil, true)
	assert.Nil(t, err)
	assert.Equal(t, 0, len(result.AnalyteMapping.ExpectedControlResults))
	assert.False(t, result.Reagents[0].ControlResults[0].IsValid)
	assert.False(t, result.Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, Preliminary, result.Status)
}

func TestCalculateControlResultIsValidAndExpectedControlResultIdWhereControlIsValid(t *testing.T) {
	defer Recover(t)

	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, &mockManager{})

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analyteMapping := setupAnalyteMappingForControlValidation()
	analyteMapping.ExpectedControlResults = []ExpectedControlResult{expectedControlResult}

	controlResult := setupControlResultForValidation(analyteMapping, uuid.New())

	result, err := analysisService.SetControlResultIsValidAndExpectedControlResultId(controlResult)
	assert.Nil(t, err)
	assert.True(t, result.IsValid)
	assert.True(t, result.IsComparedToExpectedResult)
	assert.Equal(t, expectedControlResult.ID, result.ExpectedControlResultId.UUID)
}

func TestCalculateControlResultIsValidAndExpectedControlResultIdWhereControlIsNotValid(t *testing.T) {
	defer Recover(t)

	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, &mockManager{})

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analyteMapping := setupAnalyteMappingForControlValidation()
	analyteMapping.ExpectedControlResults = []ExpectedControlResult{expectedControlResult}

	controlResult := setupControlResultForValidation(analyteMapping, uuid.New())

	result, err := analysisService.SetControlResultIsValidAndExpectedControlResultId(controlResult)
	assert.Nil(t, err)
	assert.False(t, result.IsValid)
	assert.True(t, result.IsComparedToExpectedResult)
	assert.Equal(t, expectedControlResult.ID, result.ExpectedControlResultId.UUID)
}

func TestCalculateControlResultIsValidAndExpectedControlResultIdWhereErrorOnValidatingResult(t *testing.T) {
	defer Recover(t)

	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, &mockManager{})

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       NotExists,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analyteMapping := setupAnalyteMappingForControlValidation()
	analyteMapping.ExpectedControlResults = []ExpectedControlResult{expectedControlResult}

	controlResult := setupControlResultForValidation(analyteMapping, uuid.New())

	result, err := analysisService.SetControlResultIsValidAndExpectedControlResultId(controlResult)
	assert.NotNil(t, err)
	assert.Equal(t, ErrUnsupportedExpectedControlResultFound, err)
	assert.False(t, result.IsValid)
	assert.False(t, result.IsComparedToExpectedResult)
	assert.False(t, result.ExpectedControlResultId.Valid)
}

func TestCalculateControlResultIsValidAndExpectedControlResultIdWhereResultNotValidated(t *testing.T) {
	defer Recover(t)

	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, &mockManager{})

	analyteMapping := setupAnalyteMappingForControlValidation()

	controlResult := setupControlResultForValidation(analyteMapping, uuid.New())

	result, err := analysisService.SetControlResultIsValidAndExpectedControlResultId(controlResult)
	assert.Nil(t, err)
	assert.False(t, result.IsValid)
	assert.False(t, result.IsComparedToExpectedResult)
	assert.False(t, result.ExpectedControlResultId.Valid)
}

func TestCalculateControlResultIsValidAndExpectedControlResultIdWhereExpectedControlResultSampleCodeIsWildcard(t *testing.T) {
	defer Recover(t)

	analysisService := NewAnalysisService(&analysisRepositoryMock{}, &instrumentRepositoryMock{}, nil, nil, &mockManager{})

	// Arrange
	expectedControlResult := ExpectedControlResult{
		ID:            uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:    "*",
		Operator:      Equals,
		ExpectedValue: "40",
	}
	analyteMapping := setupAnalyteMappingForControlValidation()
	analyteMapping.ExpectedControlResults = []ExpectedControlResult{expectedControlResult}
	controlResult := setupControlResultForValidation(analyteMapping, uuid.New())
	// Act
	result, err := analysisService.SetControlResultIsValidAndExpectedControlResultId(controlResult)
	// Assert
	assert.Nil(t, err)
	assert.True(t, result.IsValid)
	assert.True(t, result.IsComparedToExpectedResult)
	assert.True(t, result.ExpectedControlResultId.Valid)
}

func TestCalculateControlResultIsValidWithOperatorEqualsValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorEqualsInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorNotEqualsValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       NotEquals,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorNotEqualsInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       NotEquals,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorGreaterOrEqualValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       GreaterOrEqual,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorGreaterOrEqualInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       GreaterOrEqual,
		ExpectedValue:  "45",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorGreaterValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Greater,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorGreaterInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Greater,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorLessOrEqualValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       LessOrEqual,
		ExpectedValue:  "45",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorLessOrEqualInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       LessOrEqual,
		ExpectedValue:  "25",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorLessValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Less,
		ExpectedValue:  "45",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorLessInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Less,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorInOpenIntervalValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InOpenInterval,
		ExpectedValue:  "40",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorInOpenIntervalInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InOpenInterval,
		ExpectedValue:  "41",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithOperatorInClosedIntervalValid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InClosedInterval,
		ExpectedValue:  "39",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.True(t, result)
}

func TestCalculateControlResultIsValidWithOperatorInClosedIntervalInvalid(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InClosedInterval,
		ExpectedValue:  "40",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.Nil(t, err)
	assert.False(t, result)
}

func TestCalculateControlResultIsValidWithUnsupportedOperator(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       NotExists,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	controlResult := setupControlResultForValidation(AnalyteMapping{}, uuid.New())

	result, err := calculateControlResultIsValid(controlResult.Result, expectedControlResult)
	assert.NotNil(t, err)
	assert.Equal(t, ErrUnsupportedExpectedControlResultFound, err)
	assert.False(t, result)
}

func TestCreateAnalysisResultControlRelationsWithControlAttachedToAnalysisResult(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InClosedInterval,
		ExpectedValue:  "40",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analysisResults, instrumentRepositoryMock := setupTestDataForAnalysisResultReagentAndControlRelationCheck(true, true, &expectedControlResult)
	analysisResults[0].Reagents[0].ID = uuid.MustParse("e45a3bb9-a968-403b-9cb3-5895b5c89cde")
	analysisResults[0].Reagents[1].ID = uuid.MustParse("e45a3bb9-a968-403b-9cb3-5895b5c89cdf")
	analysisResults[0].ControlResults[0].ID = uuid.MustParse("cbb539a3-286f-4c15-a7b7-2e9adf6eab74")

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock, nil, nil, mockManager)
	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results: analysisResults,
	})
	assert.Nil(t, err)
	assert.Equal(t, 1, len(results))
	assert.Equal(t, 1, len(results[0].AnalyteMapping.ExpectedControlResults))
	assert.Equal(t, 2, len(results[0].Reagents))
	assert.Equal(t, 1, len(results[0].Reagents[0].ControlResults))
	assert.Equal(t, 1, len(results[0].Reagents[1].ControlResults))
	assert.Equal(t, false, results[0].Reagents[0].ControlResults[0].IsValid)
	assert.Equal(t, true, results[0].Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, false, results[0].Reagents[1].ControlResults[0].IsValid)
	assert.Equal(t, true, results[0].Reagents[1].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, 0, len(results[0].ControlResults))

	assert.Equal(t, 2, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 1, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 2, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
	assert.Equal(t, Final, results[0].Status)
}

func TestCreateMultipleAnalysisResultControlRelationsWithControlAttachedToAnalysisResultSet(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InClosedInterval,
		ExpectedValue:  "40",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analysisResults, instrumentRepositoryMock := setupTestDataForAnalysisResultReagentAndControlRelationCheck(true, true, &expectedControlResult)
	analysisResults[0].SampleCode = "Sample1"
	controlResults := analysisResults[0].ControlResults
	analysisResults[0].ControlResults = nil
	analysisResults2, instrumentRepositoryMock := setupTestDataForAnalysisResultReagentAndControlRelationCheck(true, true, &expectedControlResult)
	analysisResults = append(analysisResults, analysisResults2...)
	analysisResults[1].ControlResults = nil

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock, nil, nil, mockManager)
	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results:        analysisResults,
		ControlResults: controlResults,
	})
	assert.Nil(t, err)
	assert.Equal(t, 2, len(results))
	assert.Equal(t, 1, len(results[0].AnalyteMapping.ExpectedControlResults))
	assert.Equal(t, 2, len(results[0].Reagents))
	assert.Equal(t, 1, len(results[0].Reagents[0].ControlResults))
	assert.Equal(t, 1, len(results[0].Reagents[1].ControlResults))
	assert.Equal(t, false, results[0].Reagents[0].ControlResults[0].IsValid)
	assert.Equal(t, true, results[0].Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, false, results[0].Reagents[1].ControlResults[0].IsValid)
	assert.Equal(t, true, results[0].Reagents[1].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, 0, len(results[0].ControlResults))
	assert.Equal(t, 1, len(results[1].AnalyteMapping.ExpectedControlResults))
	assert.Equal(t, 2, len(results[1].Reagents))
	assert.Equal(t, 1, len(results[1].Reagents[0].ControlResults))
	assert.Equal(t, 1, len(results[1].Reagents[1].ControlResults))
	assert.Equal(t, false, results[1].Reagents[0].ControlResults[0].IsValid)
	assert.Equal(t, true, results[1].Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, false, results[1].Reagents[1].ControlResults[0].IsValid)
	assert.Equal(t, true, results[1].Reagents[1].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, 0, len(results[1].ControlResults))

	assert.Equal(t, 4, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 2, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 2, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
	assert.Equal(t, Final, results[0].Status)
	assert.Equal(t, Final, results[1].Status)
}

func TestCreateAnalysisResultReagentControlRelations(t *testing.T) {
	defer Recover(t)

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InClosedInterval,
		ExpectedValue:  "40",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analysisResults, instrumentRepositoryMock := setupTestDataForAnalysisResultReagentAndControlRelationCheck(true, true, &expectedControlResult)

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock, nil, nil, mockManager)

	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results: analysisResults,
	})
	assert.Nil(t, err)
	assert.Equal(t, 1, len(results))
	assert.Equal(t, 1, len(results[0].AnalyteMapping.ExpectedControlResults))
	assert.Equal(t, 2, len(results[0].Reagents))
	assert.Equal(t, 1, len(results[0].Reagents[0].ControlResults))
	assert.Equal(t, 1, len(results[0].Reagents[1].ControlResults))
	assert.Equal(t, false, results[0].Reagents[0].ControlResults[0].IsValid)
	assert.Equal(t, true, results[0].Reagents[0].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, false, results[0].Reagents[1].ControlResults[0].IsValid)
	assert.Equal(t, true, results[0].Reagents[1].ControlResults[0].IsComparedToExpectedResult)
	assert.Equal(t, 0, len(results[0].ControlResults))

	assert.Equal(t, 2, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 1, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 2, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
	assert.Equal(t, Final, results[0].Status)
}

func TestCreateAnalysisResultReagentRelations(t *testing.T) {
	defer Recover(t)

	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	validUntil, _ := formatTimeStringToBerlinTime("20240930162727", "20060102150405")

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("1bc041a7-5a48-4290-8f66-a3e8db64062d"),
			InstrumentAnalyte: "TESTHIVDuo_01",
			AnalyteID:         uuid.MustParse("fdc9dcd3-2133-4164-87ee-3f8a533fd18e"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("6a3d37b2-5ce0-4280-9fdc-770191594a28"),
			InstrumentAnalyte: "TESTAHBC2_E-1",
			AnalyteID:         uuid.MustParse("caeab718-833d-47e0-be6b-80d18c316ef8"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("4cc8385b-b849-457f-941e-ce193d575c71"),
			InstrumentAnalyte: "TESTHBSAG_E-1",
			AnalyteID:         uuid.MustParse("50dc8033-eefa-489d-9abc-07ad129e2782"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("f81b5918-3a5f-403f-8a56-11b93ea6d9fd"),
			InstrumentAnalyte: "TESTAHCV2_E-1",
			AnalyteID:         uuid.MustParse("a2523597-8083-48ba-b517-c9e1a95efeca"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("0b0810b7-6782-4416-8d96-bf1d45364fa6"),
			InstrumentAnalyte: "TESTSYPH_E-1",
			AnalyteID:         uuid.MustParse("0ddf53a1-bc84-40d2-8f11-570f6c82c147"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		},
	}

	instrument := Instrument{
		ID:              uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab74"),
		Name:            "TestInstrument",
		Type:            instrumentenum.TypeAnalyzer,
		ProtocolID:      uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab91"),
		ProtocolName:    "Test Protocol",
		Enabled:         true,
		ConnectionMode:  instrumentenum.ConnectionModeTCPMixed,
		ResultMode:      instrumentenum.ResultModeQualification,
		Status:          "ONLINE",
		Hostname:        "192.168.1.20",
		AnalyteMappings: analyteMappings,
	}

	regents := []Reagent{
		{
			Manufacturer:   "Roche",
			SerialNumber:   "000000001",
			LotNo:          "000000002",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: nil,
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000002",
			LotNo:          "000000003",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: nil,
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000003",
			LotNo:          "000000004",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: nil,
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000004",
			LotNo:          "000000005",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: nil,
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000005",
			LotNo:          "000000006",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: nil,
		},
	}

	analysisResults := []AnalysisResult{
		{
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[0],
			Instrument:               instrument,
			SampleCode:               "SampleCode1",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regents[0]},
			ControlResults:           []ControlResult{},
			Images:                   nil,
		}, {
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[1],
			Instrument:               instrument,
			SampleCode:               "SampleCode2",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regents[1]},
			ControlResults:           []ControlResult{},
			Images:                   nil,
		}, {
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[2],
			Instrument:               instrument,
			SampleCode:               "SampleCode3",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regents[2]},
			ControlResults:           []ControlResult{},
			Images:                   nil,
		}, {
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[3],
			Instrument:               instrument,
			SampleCode:               "SampleCode4",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regents[3]},
			ControlResults:           []ControlResult{},
			Images:                   nil,
		}, {
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[4],
			Instrument:               instrument,
			SampleCode:               "SampleCode5",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regents[4]},
			ControlResults:           []ControlResult{},
			Images:                   nil,
		},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock{}, nil, nil, mockManager)
	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results: analysisResults,
	})
	assert.Nil(t, err)
	assert.Equal(t, 5, len(results))
	assert.Equal(t, 1, len(results[0].Reagents))
	assert.Equal(t, 1, len(results[1].Reagents))
	assert.Equal(t, 1, len(results[2].Reagents))
	assert.Equal(t, 1, len(results[3].Reagents))
	assert.Equal(t, 1, len(results[4].Reagents))

	assert.Equal(t, 5, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 0, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 0, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
	assert.Equal(t, extendedMockAnalysisRepo.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(results[0].Reagents[0]))], results[0].Reagents[0].ID)
	assert.Equal(t, extendedMockAnalysisRepo.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(results[1].Reagents[0]))], results[1].Reagents[0].ID)
	assert.Equal(t, extendedMockAnalysisRepo.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(results[2].Reagents[0]))], results[2].Reagents[0].ID)
	assert.Equal(t, extendedMockAnalysisRepo.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(results[3].Reagents[0]))], results[3].Reagents[0].ID)
	assert.Equal(t, extendedMockAnalysisRepo.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(results[4].Reagents[0]))], results[4].Reagents[0].ID)
}

func TestCreateAnalysisResultWithReferencesAndCerberusIDs(t *testing.T) {
	defer Recover(t)

	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	validUntil, _ := formatTimeStringToBerlinTime("20240930162727", "20060102150405")

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("1bc041a7-5a48-4290-8f66-a3e8db64062d"),
			InstrumentAnalyte: "TESTHIVDuo_01",
			AnalyteID:         uuid.MustParse("fdc9dcd3-2133-4164-87ee-3f8a533fd18e"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("6a3d37b2-5ce0-4280-9fdc-770191594a28"),
			InstrumentAnalyte: "TESTAHBC2_E-1",
			AnalyteID:         uuid.MustParse("caeab718-833d-47e0-be6b-80d18c316ef8"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("4cc8385b-b849-457f-941e-ce193d575c71"),
			InstrumentAnalyte: "TESTHBSAG_E-1",
			AnalyteID:         uuid.MustParse("50dc8033-eefa-489d-9abc-07ad129e2782"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("f81b5918-3a5f-403f-8a56-11b93ea6d9fd"),
			InstrumentAnalyte: "TESTAHCV2_E-1",
			AnalyteID:         uuid.MustParse("a2523597-8083-48ba-b517-c9e1a95efeca"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("0b0810b7-6782-4416-8d96-bf1d45364fa6"),
			InstrumentAnalyte: "TESTSYPH_E-1",
			AnalyteID:         uuid.MustParse("0ddf53a1-bc84-40d2-8f11-570f6c82c147"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		},
	}

	instrument := Instrument{
		ID:              uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab74"),
		Name:            "TestInstrument",
		Type:            instrumentenum.TypeAnalyzer,
		ProtocolID:      uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab91"),
		ProtocolName:    "Test Protocol",
		Enabled:         true,
		ConnectionMode:  instrumentenum.ConnectionModeTCPMixed,
		ResultMode:      instrumentenum.ResultModeQualification,
		Status:          "ONLINE",
		Hostname:        "192.168.1.20",
		AnalyteMappings: analyteMappings,
	}

	controlResult := ControlResult{
		SampleCode:      "QC_Sample1",
		AnalyteMapping:  analyteMappings[1],
		Result:          "40",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("b16c53ed-3e95-468f-b891-1f48dfb7bee6")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	controlResult2 := ControlResult{
		ID:              uuid.MustParse("9530d450-380b-4be0-8358-46599b7346a3"),
		CerberusID:      utils2.UUIDToNullUUID(uuid.MustParse("9004d028-06f3-497d-a3c1-dc6674bb1b61")),
		SampleCode:      "QC_Sample2",
		AnalyteMapping:  analyteMappings[1],
		Result:          "45",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("9c216bb8-a51b-4c3a-85ea-442e4e524725")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	controlResult3 := ControlResult{
		SampleCode:      "QC_Sample3",
		AnalyteMapping:  analyteMappings[1],
		Result:          "50",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("9c216bb8-a51b-4c3a-85ea-442e4e524725")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	controlResult4 := ControlResult{
		ID:              uuid.MustParse("2472c0a4-91ed-4bdf-8482-4068ed0ead97"),
		CerberusID:      utils2.UUIDToNullUUID(uuid.MustParse("34211252-e507-406c-97e0-99699381e3de")),
		SampleCode:      "QC_Sample4",
		AnalyteMapping:  analyteMappings[1],
		Result:          "55",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("9c216bb8-a51b-4c3a-85ea-442e4e524725")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	regents := []Reagent{
		{
			Manufacturer:   "Roche",
			SerialNumber:   "000000001",
			LotNo:          "000000002",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: []ControlResult{controlResult, controlResult2},
		},
		{
			ID:             uuid.MustParse("8ecdb3b7-722e-4e21-8297-4e408061cce9"),
			CerberusID:     utils2.UUIDToNullUUID(uuid.MustParse("e11665a5-21af-49f5-b93d-e93c81965654")),
			Manufacturer:   "Roche",
			SerialNumber:   "000000002",
			LotNo:          "000000003",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: []ControlResult{controlResult, controlResult2},
		},
	}

	analysisResults := []AnalysisResult{
		{
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[0],
			deaRawMessageID:          utils2.UUIDToNullUUID(uuid.MustParse("c4d8e716-4e6f-43b8-97bd-50174234f5e4")),
			Instrument:               instrument,
			SampleCode:               "SampleCode1",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{},
			ControlResults:           []ControlResult{},
			Images:                   nil,
		}, {
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[1],
			deaRawMessageID:          utils2.UUIDToNullUUID(uuid.MustParse("0758ab50-7e97-4418-9e75-813ebf2ea6c3")),
			Instrument:               instrument,
			SampleCode:               "SampleCode2",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regents[0], regents[1]},
			ControlResults:           []ControlResult{controlResult3, controlResult4},
			Images:                   nil,
		},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock{}, nil, nil, mockManager)
	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results: analysisResults,
	})
	assert.Nil(t, err)
	assert.Equal(t, 2, len(results))
	assert.Equal(t, analysisResults[0].SampleCode, results[0].SampleCode)
	assert.Equal(t, 0, len(results[0].Reagents))
	assert.Equal(t, analysisResults[1].SampleCode, results[1].SampleCode)
	assert.Equal(t, 1, len(results[1].Reagents))
	assert.Equal(t, regents[0].LotNo, results[1].Reagents[0].LotNo)
	assert.Equal(t, regents[0].SerialNumber, results[1].Reagents[0].SerialNumber)
	assert.Equal(t, 2, len(results[1].Reagents[0].ControlResults))
	assert.ElementsMatch(t, []string{controlResult.SampleCode, controlResult3.SampleCode}, []string{results[1].Reagents[0].ControlResults[0].SampleCode, results[1].Reagents[0].ControlResults[1].SampleCode})
	assert.Equal(t, 2, len(results[1].Reagents[0].ControlResultIDs))
	assert.ElementsMatch(t, []uuid.UUID{controlResult2.ID, controlResult4.ID}, []uuid.UUID{results[1].Reagents[0].ControlResultIDs[0], results[1].Reagents[0].ControlResultIDs[1]})
	assert.Equal(t, 1, len(results[1].ReagentReferences))
	assert.Equal(t, regents[1].ID, results[1].ReagentReferences[0].ReagentID)
	assert.Equal(t, 2, len(results[1].ReagentReferences[0].ControlResults))
	assert.ElementsMatch(t, []string{controlResult.SampleCode, controlResult3.SampleCode}, []string{results[1].ReagentReferences[0].ControlResults[0].SampleCode, results[1].ReagentReferences[0].ControlResults[1].SampleCode})
	assert.Equal(t, 2, len(results[1].ReagentReferences[0].ControlResultIDs))
	assert.ElementsMatch(t, []uuid.UUID{controlResult2.ID, controlResult4.ID}, []uuid.UUID{results[1].ReagentReferences[0].ControlResultIDs[0], results[1].ReagentReferences[0].ControlResultIDs[1]})

	//ControlResult does not have a specified ID, so the system was not able to tell if the two reagents have the same ControlResults or not, because without IDs the controls cannot be matched.
	//Therefore, the system will create two separate ControlResults for the two reagents, even though we added the same ControlResults to both reagents.
	assert.Equal(t, 2, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	//3 analysisResult ControlResult relations based on the reagents and the other 2 based on the top level controlResults in the analysisResult
	assert.Equal(t, 5, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 8, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
}

func TestCreateAnalysisResultWithControlResultsWithoutReagents(t *testing.T) {
	defer Recover(t)

	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	validUntil, _ := formatTimeStringToBerlinTime("20240930162727", "20060102150405")

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("1bc041a7-5a48-4290-8f66-a3e8db64062d"),
			InstrumentAnalyte: "TESTHIVDuo_01",
			AnalyteID:         uuid.MustParse("fdc9dcd3-2133-4164-87ee-3f8a533fd18e"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("6a3d37b2-5ce0-4280-9fdc-770191594a28"),
			InstrumentAnalyte: "TESTAHBC2_E-1",
			AnalyteID:         uuid.MustParse("caeab718-833d-47e0-be6b-80d18c316ef8"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("4cc8385b-b849-457f-941e-ce193d575c71"),
			InstrumentAnalyte: "TESTHBSAG_E-1",
			AnalyteID:         uuid.MustParse("50dc8033-eefa-489d-9abc-07ad129e2782"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("f81b5918-3a5f-403f-8a56-11b93ea6d9fd"),
			InstrumentAnalyte: "TESTAHCV2_E-1",
			AnalyteID:         uuid.MustParse("a2523597-8083-48ba-b517-c9e1a95efeca"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		}, {
			ID:                uuid.MustParse("0b0810b7-6782-4416-8d96-bf1d45364fa6"),
			InstrumentAnalyte: "TESTSYPH_E-1",
			AnalyteID:         uuid.MustParse("0ddf53a1-bc84-40d2-8f11-570f6c82c147"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		},
	}

	instrument := Instrument{
		ID:              uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab74"),
		Name:            "TestInstrument",
		Type:            instrumentenum.TypeAnalyzer,
		ProtocolID:      uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab91"),
		ProtocolName:    "Test Protocol",
		Enabled:         true,
		ConnectionMode:  instrumentenum.ConnectionModeTCPMixed,
		ResultMode:      instrumentenum.ResultModeQualification,
		Status:          "ONLINE",
		Hostname:        "192.168.1.20",
		AnalyteMappings: analyteMappings,
	}

	controlResult := ControlResult{
		SampleCode:      "QC_Sample1",
		AnalyteMapping:  analyteMappings[1],
		Result:          "40",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("b16c53ed-3e95-468f-b891-1f48dfb7bee6")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	controlResult2 := ControlResult{
		ID:              uuid.MustParse("9530d450-380b-4be0-8358-46599b7346a3"),
		CerberusID:      utils2.UUIDToNullUUID(uuid.MustParse("9004d028-06f3-497d-a3c1-dc6674bb1b61")),
		SampleCode:      "QC_Sample2",
		AnalyteMapping:  analyteMappings[1],
		Result:          "45",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("9c216bb8-a51b-4c3a-85ea-442e4e524725")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	controlResult3 := ControlResult{
		SampleCode:      "QC_Sample3",
		AnalyteMapping:  analyteMappings[1],
		Result:          "50",
		deaRawMessageID: utils2.UUIDToNullUUID(uuid.MustParse("9c216bb8-a51b-4c3a-85ea-442e4e524725")),
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	analysisResults := []AnalysisResult{
		{
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[0],
			deaRawMessageID:          utils2.UUIDToNullUUID(uuid.MustParse("c4d8e716-4e6f-43b8-97bd-50174234f5e4")),
			Instrument:               instrument,
			SampleCode:               "SampleCode1",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{},
			ControlResults:           []ControlResult{controlResult3},
			Images:                   nil,
		},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock{}, nil, nil, mockManager)
	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results:        analysisResults,
		ControlResults: []ControlResult{controlResult, controlResult2},
	})
	assert.Nil(t, err)
	assert.Equal(t, 1, len(results))
	assert.Equal(t, analysisResults[0].SampleCode, results[0].SampleCode)
	assert.Equal(t, 0, len(results[0].Reagents))
	assert.Equal(t, 0, len(results[0].ReagentReferences))
	assert.Equal(t, 2, len(results[0].ControlResults))
	assert.Equal(t, 1, len(results[0].ControlResultIDs))

	assert.Equal(t, 0, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 3, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 0, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
}

func TestCreateAnalysisResultWithNonUniqueReagentsAndControlResults(t *testing.T) {
	defer Recover(t)

	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	validUntil, _ := formatTimeStringToBerlinTime("20240930162727", "20060102150405")

	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       InClosedInterval,
		ExpectedValue:  "40",
		ExpectedValue2: strToPtr("50"),
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("1bc041a7-5a48-4290-8f66-a3e8db64062d"),
			InstrumentAnalyte: "TESTHIVDuo_01",
			AnalyteID:         uuid.MustParse("fdc9dcd3-2133-4164-87ee-3f8a533fd18e"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:             "pein",
			ControlResultRequired:  true,
			ExpectedControlResults: []ExpectedControlResult{expectedControlResult},
		},
	}

	instrument := Instrument{
		ID:              uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab74"),
		Name:            "TestInstrument",
		Type:            instrumentenum.TypeAnalyzer,
		ProtocolID:      uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab91"),
		ProtocolName:    "Test Protocol",
		Enabled:         true,
		ConnectionMode:  instrumentenum.ConnectionModeTCPMixed,
		ResultMode:      instrumentenum.ResultModeQualification,
		Status:          "ONLINE",
		Hostname:        "192.168.1.20",
		AnalyteMappings: analyteMappings,
	}

	instrumentRepositoryMock := &instrumentRepositoryMock{}
	instrumentRepositoryMock.ExpectedControlResults = []ExpectedControlResult{expectedControlResult}

	controlResult := ControlResult{
		SampleCode:     "Sample1",
		AnalyteMapping: analyteMappings[0],
		Result:         "40",
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	controlResult2 := ControlResult{
		SampleCode:     "Sample1",
		AnalyteMapping: analyteMappings[0],
		Result:         "45",
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	regents := []Reagent{
		{
			Manufacturer:   "Roche",
			SerialNumber:   "000000001",
			LotNo:          "000000002",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: []ControlResult{controlResult},
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000002",
			LotNo:          "000000003",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: nil,
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000003",
			LotNo:          "000000004",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: []ControlResult{controlResult2},
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000001",
			LotNo:          "000000002",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: []ControlResult{controlResult2},
		}, {
			Manufacturer:   "Roche",
			SerialNumber:   "000000002",
			LotNo:          "000000003",
			Type:           instrumentenum.ReagentTypeStandard,
			Name:           "",
			CreatedAt:      time.Time{},
			ControlResults: []ControlResult{controlResult, controlResult2},
		},
	}

	analysisResults := []AnalysisResult{
		{
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[0],
			Instrument:               instrument,
			SampleCode:               "SampleCode1",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "pos",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 regents,
			ControlResults:           []ControlResult{controlResult},
			Images:                   nil,
		},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, instrumentRepositoryMock, nil, nil, mockManager)
	results, err := analysisService.CreateAnalysisResultsBatch(context.TODO(), AnalysisResultSet{
		Results: analysisResults,
	})
	assert.Nil(t, err)
	assert.Equal(t, 1, len(results))
	assert.Equal(t, 3, len(results[0].Reagents))
	reagentMap := make(map[string]Reagent)
	for _, reagent := range results[0].Reagents {
		reagentMap[reagent.SerialNumber+reagent.LotNo] = reagent
	}
	assert.Equal(t, 3, len(reagentMap["000000001000000002"].ControlResults))
	assert.Equal(t, 0, len(reagentMap["000000001000000002"].ControlResultIDs))
	assert.Equal(t, 3, len(reagentMap["000000002000000003"].ControlResults))
	assert.Equal(t, 0, len(reagentMap["000000002000000003"].ControlResultIDs))
	assert.Equal(t, 2, len(reagentMap["000000003000000004"].ControlResults))
	assert.Equal(t, 0, len(reagentMap["000000003000000004"].ControlResultIDs))
	assert.Equal(t, 0, len(results[0].ControlResults))

	assert.Equal(t, 3, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 6, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 8, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
}

func TestCreateControlResultBatchWithOnlyPreControlResults(t *testing.T) {
	defer Recover(t)

	controlResult, reagent := setupTestDataForStandaloneControlProcessing()
	standaloneControlResults := []StandaloneControlResult{{
		ControlResult: controlResult,
		Reagents:      []Reagent{reagent}},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock{}, nil, nil, mockManager)
	results, err := analysisService.CreateControlResultBatch(context.TODO(), standaloneControlResults)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(results))
	assert.Equal(t, 1, len(results[0].AnalyteMapping.ExpectedControlResults))
	assert.NotEqual(t, uuid.Nil, results[0].ID)
	assert.Equal(t, true, results[0].IsValid)
	assert.Equal(t, true, results[0].IsComparedToExpectedResult)

	assert.Equal(t, 0, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 0, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 1, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
}

func TestCreateControlResultBatchWithOnlyPostControlResults(t *testing.T) {
	defer Recover(t)

	controlResult, reagent := setupTestDataForStandaloneControlProcessing()

	standaloneControlResults := []StandaloneControlResult{{
		ControlResult: controlResult,
		Reagents:      []Reagent{reagent},
		ResultIDs: []uuid.UUID{uuid.MustParse("1e1a1c8b-16c4-47e4-b923-3bbe0c7360eb"),
			uuid.MustParse("4aea5a88-d01c-4eab-8c5e-9bdde98fedc9"),
			uuid.MustParse("be139961-3179-4706-bcd5-e461498a789e")}},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock{}, nil, nil, mockManager)
	results, err := analysisService.CreateControlResultBatch(context.TODO(), standaloneControlResults)
	assert.Nil(t, err)
	assert.Equal(t, 1, len(results))
	assert.Equal(t, 1, len(results[0].AnalyteMapping.ExpectedControlResults))
	assert.NotEqual(t, uuid.Nil, results[0].ID)
	assert.Equal(t, true, results[0].IsValid)
	assert.Equal(t, true, results[0].IsComparedToExpectedResult)

	assert.Equal(t, 0, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 3, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 1, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
}

func TestCreateControlResultBatch(t *testing.T) {
	defer Recover(t)

	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")

	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("c31edad9-586e-4add-bdd7-be37c28c3560"),
			InstrumentAnalyte: "TESTANALYTE",
			AnalyteID:         uuid.MustParse("fc1948d2-4381-4049-a1d3-8b010b65a0cc"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:             "pein",
			ControlResultRequired:  true,
			ExpectedControlResults: []ExpectedControlResult{expectedControlResult},
		},
	}

	controlResult1 := ControlResult{
		SampleCode:     "Sample1",
		AnalyteMapping: analyteMappings[0],
		Result:         "35",
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               uuid.UUID{},
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	reagent1 := Reagent{
		Manufacturer:   "Roche",
		SerialNumber:   "000000002",
		LotNo:          "000000003",
		Name:           "",
		Type:           instrumentenum.ReagentTypeStandard,
		CreatedAt:      time.Time{},
		ControlResults: []ControlResult{controlResult1},
	}

	controlResult, reagent := setupTestDataForStandaloneControlProcessing()

	standaloneControlResults := []StandaloneControlResult{{
		ControlResult: controlResult1,
		Reagents:      []Reagent{reagent1}}, {
		ControlResult: controlResult,
		Reagents:      []Reagent{reagent},
		ResultIDs: []uuid.UUID{uuid.MustParse("1e1a1c8b-16c4-47e4-b923-3bbe0c7360eb"),
			uuid.MustParse("4aea5a88-d01c-4eab-8c5e-9bdde98fedc9"),
			uuid.MustParse("be139961-3179-4706-bcd5-e461498a789e")}},
	}

	mockManager := &mockManager{}
	extendedMockAnalysisRepo := &extendedMockAnalysisRepo{}
	analysisService := NewAnalysisService(extendedMockAnalysisRepo, &instrumentRepositoryMock{}, nil, nil, mockManager)
	results, err := analysisService.CreateControlResultBatch(context.TODO(), standaloneControlResults)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(results))
	assert.Equal(t, 1, len(results[0].AnalyteMapping.ExpectedControlResults))
	assert.NotEqual(t, uuid.Nil, results[0].ID)
	assert.Equal(t, false, results[0].IsValid)
	assert.Equal(t, true, results[0].IsComparedToExpectedResult)
	assert.Equal(t, 1, len(results[1].AnalyteMapping.ExpectedControlResults))
	assert.NotEqual(t, uuid.Nil, results[1].ID)
	assert.Equal(t, true, results[1].IsValid)
	assert.Equal(t, true, results[1].IsComparedToExpectedResult)

	assert.Equal(t, 0, len(extendedMockAnalysisRepo.analysisResultReagentRelationDAOs))
	assert.Equal(t, 3, len(extendedMockAnalysisRepo.analysisResultControlResultRelationDAOs))
	assert.Equal(t, 2, len(extendedMockAnalysisRepo.reagentControlResultRelationDAOs))
}

func setupTestDataForAnalysisResultStatusAndControlResultValidCheck(addExpectedControlResult bool, result *ExpectedControlResult) (AnalysisResult, instrumentRepositoryMock) {
	instrumentRepositoryMock := &instrumentRepositoryMock{}
	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	validUntil, _ := formatTimeStringToBerlinTime("20240930162727", "20060102150405")

	expectedControlResults := make([]ExpectedControlResult, 0)

	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}
	expectedControlResults = append(expectedControlResults, expectedControlResult)

	if result != nil {
		expectedControlResults = append(expectedControlResults, *result)
	}

	analyteMappings := []AnalyteMapping{setupAnalyteMappingForControlValidation()}
	if addExpectedControlResult {
		analyteMappings[0].ExpectedControlResults = expectedControlResults
		instrumentRepositoryMock.ExpectedControlResults = expectedControlResults
	}

	instrument := Instrument{
		ID:              uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab74"),
		Name:            "TestInstrument",
		Type:            instrumentenum.TypeAnalyzer,
		ProtocolID:      uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab91"),
		ProtocolName:    "Test Protocol",
		Enabled:         true,
		ConnectionMode:  instrumentenum.ConnectionModeTCPMixed,
		ResultMode:      instrumentenum.ResultModeQualification,
		Status:          "ONLINE",
		Encoding:        "UTF8",
		TimeZone:        "Europe/Budapest",
		Hostname:        "192.168.1.20",
		AnalyteMappings: analyteMappings,
	}

	controlResult := setupControlResultForValidation(analyteMappings[0], instrument.ID)
	controlResult.ExpectedControlResultId = uuid.NullUUID{
		UUID:  uuid.MustParse(expectedControlResults[0].ID.String()),
		Valid: true,
	}

	regent := Reagent{
		Manufacturer:   "Roche",
		SerialNumber:   "000000001",
		LotNo:          "000000002",
		Type:           instrumentenum.ReagentTypeStandard,
		Name:           "",
		CreatedAt:      time.Time{},
		ControlResults: []ControlResult{controlResult},
	}

	analysisResult := AnalysisResult{
		AnalysisRequest: AnalysisRequest{},
		AnalyteMapping:  analyteMappings[0],
		Instrument:      instrument,
		SampleCode:      "",
		deaRawMessageID: uuid.NullUUID{
			UUID:  uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Valid: true,
		},
		Result:                   "",
		ResultMode:               instrumentenum.ResultModeQualification,
		Status:                   Final,
		ResultYieldDateTime:      &resultYieldedAt,
		ValidUntil:               validUntil,
		Operator:                 "",
		TechnicalReleaseDateTime: nil,
		InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
		Edited:                   false,
		EditReason:               "",
		IsInvalid:                false,
		WarnFlag:                 false,
		Warnings:                 nil,
		ChannelResults:           nil,
		ExtraValues:              nil,
		Reagents:                 []Reagent{regent},
		ControlResults:           nil,
		Images:                   nil,
	}

	return analysisResult, *instrumentRepositoryMock
}

func setupAnalyteMappingForControlValidation() AnalyteMapping {
	return AnalyteMapping{
		ID:                uuid.MustParse("c31edad9-586e-4add-bdd7-be37c28c3560"),
		InstrumentAnalyte: "TESTANALYTE",
		AnalyteID:         uuid.MustParse("fc1948d2-4381-4049-a1d3-8b010b65a0cc"),
		ChannelMappings: []ChannelMapping{
			{
				InstrumentChannel: "TestInstrumentChannel",
				ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
			},
		},
		ResultMappings: []ResultMapping{
			{
				Key:   "pos",
				Value: "pos",
				Index: 0,
			},
			{
				Key:   "neg",
				Value: "neg",
				Index: 1,
			},
		},
		ResultType:            "pein",
		ControlResultRequired: true,
	}
}

func setupControlResultForValidation(analyteMapping AnalyteMapping, instrumentId uuid.UUID) ControlResult {
	return ControlResult{
		SampleCode:                 "Sample1",
		AnalyteMapping:             analyteMapping,
		Result:                     "40",
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 time.Now(),
		InstrumentID:               instrumentId,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}
}

func setupTestDataForAnalysisResultReagentAndControlRelationCheck(addExpectedControlResult bool, useOnlyTheIncludedExpectedResult bool, result *ExpectedControlResult) ([]AnalysisResult, instrumentRepositoryMock) {
	instrumentRepositoryMock := &instrumentRepositoryMock{}
	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")
	validUntil, _ := formatTimeStringToBerlinTime("20240930162727", "20060102150405")

	expectedControlResults := make([]ExpectedControlResult, 0)

	if !useOnlyTheIncludedExpectedResult {
		expectedControlResult := ExpectedControlResult{
			ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			SampleCode:     "Sample1",
			Operator:       Equals,
			ExpectedValue:  "40",
			ExpectedValue2: nil,
			CreatedAt:      expectedControlResultCreatedAt,
			DeletedAt:      nil,
			CreatedBy:      uuid.UUID{},
			DeletedBy:      uuid.NullUUID{},
		}
		expectedControlResults = append(expectedControlResults, expectedControlResult)
	}

	if result != nil {
		expectedControlResults = append(expectedControlResults, *result)
	}

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("c31edad9-586e-4add-bdd7-be37c28c3560"),
			InstrumentAnalyte: "TESTANALYTE",
			AnalyteID:         uuid.MustParse("fc1948d2-4381-4049-a1d3-8b010b65a0cc"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:            "pein",
			ControlResultRequired: true,
		},
	}
	if addExpectedControlResult {
		analyteMappings[0].ExpectedControlResults = expectedControlResults
		instrumentRepositoryMock.ExpectedControlResults = expectedControlResults
	}

	instrument := Instrument{
		ID:              uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab74"),
		Name:            "TestInstrument",
		Type:            instrumentenum.TypeAnalyzer,
		ProtocolID:      uuid.MustParse("abb539a3-286f-4c15-a7b7-2e9adf6eab91"),
		ProtocolName:    "Test Protocol",
		Enabled:         true,
		ConnectionMode:  instrumentenum.ConnectionModeTCPMixed,
		ResultMode:      instrumentenum.ResultModeQualification,
		Status:          "ONLINE",
		Encoding:        "UTF8",
		TimeZone:        "Europe/Budapest",
		Hostname:        "192.168.1.20",
		AnalyteMappings: analyteMappings,
	}

	controlResult := ControlResult{
		SampleCode:     "Sample1",
		AnalyteMapping: analyteMappings[0],
		Result:         "40",
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               instrument.ID,
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	regent := Reagent{
		Manufacturer:   "Roche",
		SerialNumber:   "000000001",
		LotNo:          "000000002",
		Type:           instrumentenum.ReagentTypeStandard,
		Name:           "",
		CreatedAt:      time.Time{},
		ControlResults: nil,
	}

	regent2 := Reagent{
		Manufacturer:   "Roche",
		SerialNumber:   "000000002",
		LotNo:          "000000003",
		Type:           instrumentenum.ReagentTypeStandard,
		Name:           "",
		CreatedAt:      time.Time{},
		ControlResults: nil,
	}

	analysisResults := []AnalysisResult{
		{
			AnalysisRequest:          AnalysisRequest{},
			AnalyteMapping:           analyteMappings[0],
			Instrument:               instrument,
			SampleCode:               "SampleCode1",
			MessageInID:              uuid.MustParse("92a2ba34-d891-4a1b-89fb-e0c4d717f729"),
			Result:                   "",
			ResultMode:               instrumentenum.ResultModeQualification,
			Status:                   Final,
			ResultYieldDateTime:      &resultYieldedAt,
			ValidUntil:               validUntil,
			Operator:                 "",
			TechnicalReleaseDateTime: nil,
			InstrumentRunID:          uuid.MustParse("c0dbcfb6-6a90-4ab6-bcab-0cfbec4abd06"),
			Edited:                   false,
			EditReason:               "",
			IsInvalid:                false,
			WarnFlag:                 false,
			Warnings:                 nil,
			ChannelResults:           nil,
			ExtraValues:              nil,
			Reagents:                 []Reagent{regent, regent2},
			ControlResults:           []ControlResult{controlResult},
			Images:                   nil,
		},
	}

	return analysisResults, *instrumentRepositoryMock
}

func setupTestDataForStandaloneControlProcessing() (ControlResult, Reagent) {
	resultYieldedAt, _ := formatTimeStringToBerlinTime("20240927162727", "20060102150405")
	expectedControlResultCreatedAt, _ := formatTimeStringToBerlinTime("20240925162727", "20060102150405")

	expectedControlResult := ExpectedControlResult{
		ID:             uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
		SampleCode:     "Sample1",
		Operator:       Equals,
		ExpectedValue:  "40",
		ExpectedValue2: nil,
		CreatedAt:      expectedControlResultCreatedAt,
		DeletedAt:      nil,
		CreatedBy:      uuid.UUID{},
		DeletedBy:      uuid.NullUUID{},
	}

	expectedControlResults := []ExpectedControlResult{expectedControlResult}

	analyteMappings := []AnalyteMapping{
		{
			ID:                uuid.MustParse("c31edad9-586e-4add-bdd7-be37c28c3560"),
			InstrumentAnalyte: "TESTANALYTE",
			AnalyteID:         uuid.MustParse("fc1948d2-4381-4049-a1d3-8b010b65a0cc"),
			ChannelMappings: []ChannelMapping{
				{
					InstrumentChannel: "TestInstrumentChannel",
					ChannelID:         uuid.MustParse("6ded3ef2-4f98-45bb-b0d5-3ff3bd294d8b"),
				},
			},
			ResultMappings: []ResultMapping{
				{
					Key:   "pos",
					Value: "pos",
					Index: 0,
				},
				{
					Key:   "neg",
					Value: "neg",
					Index: 1,
				},
			},
			ResultType:             "pein",
			ControlResultRequired:  true,
			ExpectedControlResults: expectedControlResults,
		},
	}

	controlResult := ControlResult{
		SampleCode:     "Sample1",
		AnalyteMapping: analyteMappings[0],
		Result:         "40",
		ExpectedControlResultId: uuid.NullUUID{
			UUID:  uuid.MustParse("5d175eb3-e70f-405e-ab33-c15a854f17a0"),
			Valid: true,
		},
		IsValid:                    false,
		IsComparedToExpectedResult: false,
		ExaminedAt:                 resultYieldedAt,
		InstrumentID:               uuid.UUID{},
		Warnings:                   nil,
		ChannelResults:             nil,
		ExtraValues:                nil,
	}

	reagent := Reagent{
		Manufacturer:   "Roche",
		SerialNumber:   "000000001",
		LotNo:          "000000002",
		Type:           instrumentenum.ReagentTypeStandard,
		Name:           "",
		CreatedAt:      time.Time{},
		ControlResults: []ControlResult{controlResult},
	}

	return controlResult, reagent
}

type mockManager struct {
	AnalysisResultsForProcessing          []AnalysisResult
	StandaloneControlResultsForProcessing []StandaloneControlResult
	AnalysisRequestsSentForProcessing     []AnalysisRequest
}

func (m *mockManager) SetCallbackHandler(eventHandler SkeletonCallbackHandlerV1) {

}
func (m *mockManager) GetCallbackHandler() SkeletonCallbackHandlerV1 {
	return nil
}
func (m *mockManager) SendAnalysisRequestsForProcessing(analysisRequests []AnalysisRequest) {
	m.AnalysisRequestsSentForProcessing = append(m.AnalysisRequestsSentForProcessing, analysisRequests...)
}
func (m *mockManager) GetProcessableAnalysisRequestQueue() *utils.ConcurrentQueue[[]AnalysisRequest] {
	return nil
}
func (m *mockManager) SendResultForProcessing(analysisResult AnalysisResult) {
	m.AnalysisResultsForProcessing = append(m.AnalysisResultsForProcessing, analysisResult)
}
func (m *mockManager) SendControlResultForProcessing(standaloneControlResult StandaloneControlResult) {
	m.StandaloneControlResultsForProcessing = append(m.StandaloneControlResultsForProcessing, standaloneControlResult)
}
func (m *mockManager) GetResultChan() chan AnalysisResult {
	return nil
}
func (m *mockManager) GetControlResultChan() chan StandaloneControlResult {
	return nil
}

func (m *mockManager) SendAnalyteMappingsToValidateControlResults(analyteMappingIds []uuid.UUID) {}
func (m *mockManager) GetControlValidationChan() chan []uuid.UUID {
	return nil
}

func (m *mockManager) SendControlResultIdsToAnalysisResultStatusRecalculation(controlResultIds []uuid.UUID) {
}
func (m *mockManager) GetAnalysisResultStatusRecalculationChan() chan []uuid.UUID {
	return nil
}

type extendedMockAnalysisRepo struct {
	analysisRepositoryMock
	analysisResultControlResultRelationDAOs []analysisResultControlResultRelationDAO
	analysisResultReagentRelationDAOs       []analysisResultReagentRelationDAO
	reagentControlResultRelationDAOs        []reagentControlResultRelationDAO
	cerberusQueueItemDao                    cerberusQueueItemDAO
	uniqueReagentIDMap                      map[string]uuid.UUID
}

func (r *extendedMockAnalysisRepo) CreateAnalysisResultQueueItem(ctx context.Context, analysisResults []AnalysisResult) (uuid.UUID, error) {
	log.Trace().Int("analysisResultCount", len(analysisResults)).Msg("Creating analysis result queue item")

	if len(analysisResults) < 1 {
		return uuid.Nil, nil
	}
	analysisResultSetTOs, err := convertAnalysisResultsToTOs(analysisResults)
	if err != nil {
		log.Error().Err(err).Msg(msgConvertAnalysisResultsFailed)
		return uuid.Nil, ErrConvertAnalysisResultsFailed
	}
	jsonData, err := json.Marshal(analysisResultSetTOs)
	if err != nil {
		log.Error().Err(err).
			Interface("analysisResultSets", analysisResultSetTOs).
			Msg("Failed to marshal analysis results, skipping further processing until manual intervention")
		return uuid.Nil, ErrMarshalAnalysisResultsFailed
	}

	cerberusQueueItem := cerberusQueueItemDAO{
		ID:          uuid.New(),
		JsonMessage: string(jsonData),
		DataType:    AnalysisResultDataType,
	}
	r.cerberusQueueItemDao = cerberusQueueItem
	return cerberusQueueItem.ID, nil
}

func (r *extendedMockAnalysisRepo) CreateReagentBatch(ctx context.Context, reagents []Reagent) ([]Reagent, error) {
	r.uniqueReagentIDMap = make(map[string]uuid.UUID)
	for i, reagent := range reagents {
		if _, ok := r.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(reagent))]; !ok {
			newReagentId := reagents[i].ID
			if reagents[i].ID == uuid.Nil {
				newReagentId = uuid.New()
				reagents[i].ID = newReagentId
			}
			r.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(reagent))] = newReagentId
		} else {
			reagents[i].ID = r.uniqueReagentIDMap[getUniqueReagentString(convertReagentToDAO(reagent))]
		}
	}
	return reagents, nil
}

func (r *extendedMockAnalysisRepo) CreateControlResultBatch(ctx context.Context, controlResults []ControlResult) ([]ControlResult, error) {
	for i := range controlResults {
		if controlResults[i].ID == uuid.Nil {
			controlResults[i].ID = uuid.New()
		}
	}
	return controlResults, nil
}

func (r *extendedMockAnalysisRepo) CreateReagentControlResultRelations(ctx context.Context, relationDAOs []reagentControlResultRelationDAO) error {
	r.reagentControlResultRelationDAOs = relationDAOs
	return nil
}

func (r *extendedMockAnalysisRepo) CreateAnalysisResultControlResultRelations(ctx context.Context, relationDAOs []analysisResultControlResultRelationDAO) error {
	r.analysisResultControlResultRelationDAOs = relationDAOs
	return nil
}

func (r *extendedMockAnalysisRepo) CreateAnalysisResultReagentRelations(ctx context.Context, relationDAOs []analysisResultReagentRelationDAO) error {
	r.analysisResultReagentRelationDAOs = relationDAOs
	return nil
}

func (r *extendedMockAnalysisRepo) GetLatestControlResultsByReagent(ctx context.Context, reagent Reagent, resultYieldTime *time.Time, analyteMapping AnalyteMapping, instrumentId uuid.UUID, instrumentModule *string, ControlResultSearchDays int) ([]ControlResult, error) {
	return nil, nil
}

func (r *extendedMockAnalysisRepo) GetUnprocessedControlResultIDs(ctx context.Context) ([]uuid.UUID, error) {
	return nil, nil
}
func (r *extendedMockAnalysisRepo) GetControlReagentRelationsByControlResultIDs(ctx context.Context, controlIDs []uuid.UUID) (map[uuid.UUID][]uuid.UUID, error) {
	return nil, nil
}

func (r *extendedMockAnalysisRepo) WithTransaction(tx db.DbConnection) AnalysisRepository {
	return r
}

func formatTimeStringToBerlinTime(timeString, format string) (time.Time, error) {
	location, err := timezone.EuropeBerlin.GetLocation()
	if err != nil {
		log.Error().Err(err).Msg("Can not load Location")
		return time.Time{}, err
	}

	return time.ParseInLocation(format, timeString, location)
}
