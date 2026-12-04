package skeleton

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/blutspende/bloodlab-common/db"
	"github.com/blutspende/bloodlab-common/instrumentenum"
	"github.com/blutspende/bloodlab-common/utils"
	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

const (
	msgFailedToCreateTransaction = "failed to create transaction"
)

var (
	ErrAnalysisRequestWithMatchingWorkItemIdFound = errors.New("analysis request with matching workitem id found")
	ErrUnsupportedExpectedControlResultFound      = errors.New("unsupported expected control result operator found")
	ErrNoMatchingAnalyteMappingFound              = errors.New("no matching analyte mapping found")
)

type AnalysisService interface {
	CreateAnalysisRequests(ctx context.Context, analysisRequests []AnalysisRequest) error
	ProcessAnalysisRequests(ctx context.Context, analysisRequests []AnalysisRequest) error
	RevokeAnalysisRequests(ctx context.Context, workItemIDs []uuid.UUID) error
	ReexamineAnalysisRequestsBatch(ctx context.Context, workItemIDs []uuid.UUID) error
	CreateAnalysisResultsBatch(ctx context.Context, analysisResults AnalysisResultSet) ([]AnalysisResult, error)
	ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents(analysisResultSet AnalysisResultSet) []AnalysisResult
	CreateControlResultBatch(ctx context.Context, controlResults []StandaloneControlResult) ([]StandaloneControlResult, error)
	GetAnalysisResultsByIDsWithRecalculatedStatus(ctx context.Context, analysisResultIDs []uuid.UUID, reValidateControlResult bool) ([]AnalysisResult, error)
	ValidateAndUpdatingExistingControlResults(ctx context.Context, analyteMappingIds []uuid.UUID) error
	AnalysisResultStatusRecalculationAndSendForProcessingIfFinal(ctx context.Context, controlResultIds []uuid.UUID) error
	QueueAnalysisResults(ctx context.Context, results []AnalysisResult) error
	QueueControlResults(ctx context.Context, standaloneControlResults []StandaloneControlResult) error
	RetransmitResult(ctx context.Context, resultID uuid.UUID) error
	ProcessStuckImagesToDEA(ctx context.Context)
	ProcessStuckImagesToCerberus(ctx context.Context)
	SaveCerberusIDsForAnalysisResultBatchItems(ctx context.Context, analysisResults []AnalysisResultBatchItemInfo)
	SaveCerberusIDsForControlResultBatchItems(ctx context.Context, controlResults []ResultBatchItem)
	SaveCerberusIDsForReagentBatchItems(ctx context.Context, reagents []ResultBatchItem)
	SetAnalysisResultStatusBasedOnControlResults(ctx context.Context, analysisResult AnalysisResult, commonControlResults []ControlResult, reValidateControlResult bool) (AnalysisResult, error)
	SetControlResultIsValidAndExpectedControlResultId(controlResult ControlResult) (ControlResult, error)
	GetAnalysisResultIDsNotSavedIntoCerberusByAnalysisResultIDMap(ctx context.Context, analysisResultIDMap map[uuid.UUID]interface{}) (map[uuid.UUID]interface{}, error)
	GetAnalysisResultsBySampleCodes(ctx context.Context, sampleCodes []string, cutoffDays int) (map[string][]AnalysisResult, error)
}

type analysisService struct {
	analysisRepository   AnalysisRepository
	instrumentRepository InstrumentRepository
	deaClient            DeaClientV1
	cerberusClient       CerberusClient
	manager              Manager
}

func NewAnalysisService(analysisRepository AnalysisRepository, instrumentRepository InstrumentRepository, deaClient DeaClientV1, cerberusClient CerberusClient, manager Manager) AnalysisService {
	return &analysisService{
		analysisRepository:   analysisRepository,
		instrumentRepository: instrumentRepository,
		deaClient:            deaClient,
		cerberusClient:       cerberusClient,
		manager:              manager,
	}
}

func (as *analysisService) CreateAnalysisRequests(ctx context.Context, analysisRequests []AnalysisRequest) error {
	ts := time.Now().UTC()
	for i := range analysisRequests {
		if analysisRequests[i].ID == uuid.Nil {
			analysisRequests[i].ID = uuid.New()
		}
		analysisRequests[i].CreatedAt = ts
	}
	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		return err
	}
	savedIDs, err := as.analysisRepository.WithTransaction(tx).CreateAnalysisRequestsBatch(ctx, analysisRequests)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	savedIDsMap := make(map[uuid.UUID]any)
	for i := range savedIDs {
		savedIDsMap[savedIDs[i]] = nil
	}
	extraValuesMap := make(map[uuid.UUID][]ExtraValue)
	analysisRequestsToProcess := make([]AnalysisRequest, 0)
	for i := range analysisRequests {
		if _, ok := savedIDsMap[analysisRequests[i].ID]; !ok {
			continue
		}
		extraValuesMap[analysisRequests[i].ID] = analysisRequests[i].ExtraValues
		analysisRequestsToProcess = append(analysisRequestsToProcess, analysisRequests[i])
	}

	err = as.analysisRepository.WithTransaction(tx).CreateAnalysisRequestExtraValues(ctx, extraValuesMap)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	err = tx.Commit()
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	as.manager.SendAnalysisRequestsForProcessing(analysisRequestsToProcess)

	return nil
}

func (as *analysisService) ProcessAnalysisRequests(ctx context.Context, analysisRequests []AnalysisRequest) error {
	completableRequestCount := 0
	processedAnalysisRequestIDs := make([]uuid.UUID, 0)

	for _, request := range analysisRequests {
		analysisResults, err := as.analysisRepository.GetAnalysisResultsBySampleCodeAndAnalyteID(ctx, request.SampleCode, request.AnalyteID)
		if err != nil {
			log.Debug().Err(err).Str("requestID", request.ID.String()).Msg("Failed to load analysis results for the request")
			return err
		}
		for i := range analysisResults {
			analysisResults[i], err = as.SetAnalysisResultStatusBasedOnControlResults(ctx, analysisResults[i], nil, false)
			if err != nil {
				return err
			}
		}

		tx, err := as.analysisRepository.CreateTransaction(ctx)
		if err != nil {
			log.Error().Err(err).Msg(msgFailedToCreateTransaction)
			return err
		}

		err = as.analysisRepository.WithTransaction(tx).UpdateStatusAnalysisResultsBatch(ctx, analysisResults)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		if err = tx.Commit(); err != nil {
			_ = tx.Rollback()
			return err
		}

		processedAnalysisRequestIDs = append(processedAnalysisRequestIDs, request.ID)

		if len(analysisResults) < 1 {
			continue
		}

		completableRequestCount++

		for i := range analysisResults {
			analysisResults[i].AnalysisRequest = request
			as.manager.SendResultForProcessing(analysisResults[i])
		}
	}

	_ = as.analysisRepository.MarkAnalysisRequestsAsProcessed(ctx, processedAnalysisRequestIDs)

	log.Trace().Msgf("%d processed request(s) has results out from %d", completableRequestCount, len(analysisRequests))

	return nil
}

func (as *analysisService) RevokeAnalysisRequests(ctx context.Context, workItemIDs []uuid.UUID) error {
	log.Trace().Msgf("Revoking %d work-item(s) by IDs", len(workItemIDs))
	analysisRequests, err := as.analysisRepository.GetAnalysisRequestsByWorkItemIDs(ctx, workItemIDs)
	if err != nil {
		return ErrRevokeAnalysisRequestsFailed
	}
	err = as.analysisRepository.DeleteAnalysisRequestExtraValues(ctx, workItemIDs)
	if err != nil {
		return ErrRevokeAnalysisRequestsFailed
	}
	err = as.analysisRepository.RevokeAnalysisRequests(ctx, workItemIDs)
	if err != nil {
		return ErrRevokeAnalysisRequestsFailed
	}
	as.manager.GetCallbackHandler().RevokeAnalysisRequests(analysisRequests)

	return nil
}

func (as *analysisService) ReexamineAnalysisRequestsBatch(ctx context.Context, workItemIDs []uuid.UUID) error {
	log.Trace().Msgf("Reexamine %d work-item(s) by IDs", len(workItemIDs))
	err := as.analysisRepository.IncreaseReexaminationRequestedCount(ctx, workItemIDs)
	if err != nil {
		return err
	}
	analysisRequests, err := as.analysisRepository.GetAnalysisRequestsByWorkItemIDs(ctx, workItemIDs)
	if err != nil {
		return err
	}
	as.manager.GetCallbackHandler().ReexamineAnalysisRequests(analysisRequests)

	return nil
}

func (as *analysisService) CreateAnalysisResultsBatch(ctx context.Context, analysisResults AnalysisResultSet) ([]AnalysisResult, error) {
	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		log.Error().Err(err).Msg(msgFailedToCreateTransaction)
		return nil, err
	}
	savedResultDataList, err := as.createAnalysisResultsBatch(ctx, tx, analysisResults)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		_ = tx.Rollback()
		return nil, err
	}

	savedAnalysisResults := as.ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents(savedResultDataList)

	return savedAnalysisResults, nil
}

// ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents prepares results for submission.
// Merges shared Reagents and ControlResults into each AnalysisResult and removes duplicates.
// Separates known Cerberus Reagents and ControlResults into references or IDs while retaining new records.
func (as *analysisService) ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents(analysisResultSet AnalysisResultSet) []AnalysisResult {
	savedAnalysisResults := analysisResultSet.Results
	for i := range savedAnalysisResults {
		savedAnalysisResults[i].Reagents = append(savedAnalysisResults[i].Reagents, analysisResultSet.Reagents...)
		if len(savedAnalysisResults[i].Reagents) != 0 {
			//gathering unique Reagents By ID and the unique ControlResults by ID that are connected to the reagents
			reagentMap := make(map[uuid.UUID]Reagent)
			controlMapByReagentID := make(map[uuid.UUID]map[uuid.UUID]ControlResult)
			for j := range savedAnalysisResults[i].Reagents {
				if _, ok := reagentMap[savedAnalysisResults[i].Reagents[j].ID]; !ok {
					reagentMap[savedAnalysisResults[i].Reagents[j].ID] = savedAnalysisResults[i].Reagents[j]
					controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID] = make(map[uuid.UUID]ControlResult)
				}
				for k := range analysisResultSet.ControlResults {
					if _, ok := controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID][analysisResultSet.ControlResults[k].ID]; !ok {
						controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID][analysisResultSet.ControlResults[k].ID] = analysisResultSet.ControlResults[k]
					}
				}
				for k := range savedAnalysisResults[i].ControlResults {
					if _, ok := controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID][savedAnalysisResults[i].ControlResults[k].ID]; !ok {
						controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID][savedAnalysisResults[i].ControlResults[k].ID] = savedAnalysisResults[i].ControlResults[k]
					}
				}
				for k := range savedAnalysisResults[i].Reagents[j].ControlResults {
					if _, ok := controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID][savedAnalysisResults[i].Reagents[j].ControlResults[k].ID]; !ok {
						controlMapByReagentID[savedAnalysisResults[i].Reagents[j].ID][savedAnalysisResults[i].Reagents[j].ControlResults[k].ID] = savedAnalysisResults[i].Reagents[j].ControlResults[k]
					}
				}
			}

			//separating the ControlResults and Reagents that Cerberus knows about from the new records to minimize the amount of data sent
			newReagents := make([]Reagent, 0)
			existingReagents := make([]ReagentReference, 0)
			for reagentID := range reagentMap {
				newControlResults := make([]ControlResult, 0)
				existingControlResults := make([]uuid.UUID, 0)
				for controlID := range controlMapByReagentID[reagentID] {
					if controlMapByReagentID[reagentID][controlID].CerberusID.Valid {
						existingControlResults = append(existingControlResults, controlID)
					} else {
						newControlResults = append(newControlResults, controlMapByReagentID[reagentID][controlID])
					}
				}

				if reagentMap[reagentID].CerberusID.Valid {
					existingReagents = append(existingReagents, ReagentReference{
						ReagentID:        reagentID,
						ControlResultIDs: existingControlResults,
						ControlResults:   newControlResults,
					})
				} else {
					reagent := reagentMap[reagentID]
					reagent.ControlResults = newControlResults
					reagent.ControlResultIDs = existingControlResults
					newReagents = append(newReagents, reagent)
				}
			}

			savedAnalysisResults[i].Reagents = newReagents
			savedAnalysisResults[i].ReagentReferences = existingReagents
			savedAnalysisResults[i].ControlResults = nil
		} else {
			savedAnalysisResults[i].ControlResults = append(savedAnalysisResults[i].ControlResults, analysisResultSet.ControlResults...)
			newControlResults := make([]ControlResult, 0)
			existingControlResults := make([]uuid.UUID, 0)
			for k, controlResult := range savedAnalysisResults[i].ControlResults {
				if controlResult.CerberusID.Valid {
					existingControlResults = append(existingControlResults, savedAnalysisResults[i].ControlResults[k].ID)
				} else {
					newControlResults = append(newControlResults, savedAnalysisResults[i].ControlResults[k])
				}
			}
			savedAnalysisResults[i].ControlResults = newControlResults
			savedAnalysisResults[i].ControlResultIDs = existingControlResults
		}
	}
	return savedAnalysisResults
}

func (as *analysisService) createAnalysisResultsBatch(ctx context.Context, tx db.DbConnection, analysisResultSet AnalysisResultSet) (AnalysisResultSet, error) {
	var err error
	for i := range analysisResultSet.Results {
		if analysisResultSet.Results[i].SampleCode == "" {
			return analysisResultSet, fmt.Errorf("sample code missing at index %d", i)
		}
		if analysisResultSet.Results[i].AnalyteMapping.ID == uuid.Nil {
			return analysisResultSet, fmt.Errorf("analyte mapping ID is missing at index: %d", i)
		}
		if analysisResultSet.Results[i].Instrument.ID == uuid.Nil {
			return analysisResultSet, fmt.Errorf("instrument ID is missing at index: %d", i)
		}
		if analysisResultSet.Results[i].MessageInID == uuid.Nil {
			return analysisResultSet, fmt.Errorf("message in ID is missing at index: %d", i)
		}
		if analysisResultSet.Results[i].ResultMode == "" {
			analysisResultSet.Results[i].ResultMode = analysisResultSet.Results[i].Instrument.ResultMode
		}
		analysisResultSet.Results[i], err = as.SetAnalysisResultStatusBasedOnControlResults(ctx, analysisResultSet.Results[i], analysisResultSet.ControlResults, true)
		if err != nil {
			return analysisResultSet, err
		}
		for j, reagent := range analysisResultSet.Results[i].Reagents {
			if reagent.Type != instrumentenum.ReagentTypeStandard && reagent.Type != instrumentenum.ReagentTypeDiluent {
				return analysisResultSet, fmt.Errorf("invalid type '%s' for reagent at index %d in analysis result at index %d", reagent.Type, j, i)
			}
		}
	}
	for i := range analysisResultSet.Reagents {
		if analysisResultSet.Reagents[i].Type != instrumentenum.ReagentTypeStandard && analysisResultSet.Reagents[i].Type != instrumentenum.ReagentTypeDiluent {
			return analysisResultSet, fmt.Errorf("invalid type '%s' for reagent at index %d", analysisResultSet.Reagents[i].Type, i)
		}
	}
	for i := range analysisResultSet.ControlResults {
		if analysisResultSet.ControlResults[i].InstrumentID == uuid.Nil {
			return AnalysisResultSet{}, fmt.Errorf("missing instrumentID on standalone control result at index %d", i)
		}
		if analysisResultSet.ControlResults[i].AnalyteMapping.ID == uuid.Nil {
			return AnalysisResultSet{}, fmt.Errorf("missing analyte mapping ID on standalone control result at index %d", i)
		}
	}
	analysisResultSet.Results, err = as.analysisRepository.WithTransaction(tx).CreateAnalysisResultsBatch(ctx, analysisResultSet.Results)
	if err != nil {
		return analysisResultSet, err
	}
	analysisResultSet.Reagents, err = as.analysisRepository.WithTransaction(tx).CreateReagentBatch(ctx, analysisResultSet.Reagents)
	if err != nil {
		return analysisResultSet, err
	}

	for i := range analysisResultSet.ControlResults {
		analysisResultSet.ControlResults[i], err = as.SetControlResultIsValidAndExpectedControlResultId(analysisResultSet.ControlResults[i])
		if err != nil {
			return analysisResultSet, err
		}
	}

	analysisResultSet.ControlResults, err = as.analysisRepository.WithTransaction(tx).CreateControlResultBatch(ctx, analysisResultSet.ControlResults)
	if err != nil {
		return analysisResultSet, err
	}

	extraValuesMap := make(map[uuid.UUID][]ExtraValue)
	warningsMap := make(map[uuid.UUID][]string)
	reagentsMap := make(map[uuid.UUID][]Reagent)

	for i := range analysisResultSet.Results {
		extraValuesMap[analysisResultSet.Results[i].ID] = analysisResultSet.Results[i].ExtraValues
		warningsMap[analysisResultSet.Results[i].ID] = analysisResultSet.Results[i].Warnings
		reagentsMap[analysisResultSet.Results[i].ID] = analysisResultSet.Results[i].Reagents
	}

	err = as.analysisRepository.WithTransaction(tx).CreateAnalysisResultExtraValues(ctx, extraValuesMap)
	if err != nil {
		return analysisResultSet, err
	}

	err = as.analysisRepository.WithTransaction(tx).CreateWarnings(ctx, warningsMap)
	if err != nil {
		return analysisResultSet, err
	}

	for i := range analysisResultSet.Results {
		quantitativeChannelResultsMap := make(map[uuid.UUID]map[string]string)
		channelImagesMap := make(map[uuid.NullUUID][]Image)
		channelResultIDs, err := as.analysisRepository.WithTransaction(tx).CreateChannelResults(ctx, analysisResultSet.Results[i].ChannelResults, analysisResultSet.Results[i].ID)
		if err != nil {
			return analysisResultSet, err
		}
		for j := range analysisResultSet.Results[i].ChannelResults {
			if len(channelResultIDs) > j {
				analysisResultSet.Results[i].ChannelResults[j].ID = channelResultIDs[j]
			}
			quantitativeChannelResultsMap[channelResultIDs[j]] = analysisResultSet.Results[i].ChannelResults[j].QuantitativeResults
			channelImagesMap[uuid.NullUUID{UUID: channelResultIDs[j], Valid: true}] = analysisResultSet.Results[i].ChannelResults[j].Images
		}
		err = as.analysisRepository.WithTransaction(tx).CreateChannelResultQuantitativeValues(ctx, quantitativeChannelResultsMap)
		if err != nil {
			return analysisResultSet, err
		}

		analysisResultSet.Results[i].ControlResults, err = as.analysisRepository.WithTransaction(tx).CreateControlResultBatch(ctx, analysisResultSet.Results[i].ControlResults)
		if err != nil {
			return analysisResultSet, err
		}
	}

	reagentsMapWithIds, err := as.createReagentsByAnalysisResultID(ctx, tx, reagentsMap)
	if err != nil {
		return analysisResultSet, err
	}

	reagentMapByAnalysisResultID, err := as.analysisRepository.WithTransaction(tx).CreateControlResultsFromReagents(ctx, reagentsMapWithIds)
	if err != nil {
		return analysisResultSet, err
	}
	resultRelationsMap := make(map[uuid.UUID]map[uuid.UUID][]uuid.UUID)
	for i, result := range analysisResultSet.Results {
		if _, ok := resultRelationsMap[result.ID]; !ok {
			resultRelationsMap[result.ID] = make(map[uuid.UUID][]uuid.UUID)
		}
		for j, reagent := range result.Reagents {
			analysisResultSet.Results[i].Reagents[j].ID = reagentsMapWithIds[result.ID][j].ID
			//an empty slice initialization is needed for the data structure to link reagents without any control results and to add common control results to link at later stages
			if _, ok := resultRelationsMap[result.ID][analysisResultSet.Results[i].Reagents[j].ID]; !ok {
				resultRelationsMap[result.ID][analysisResultSet.Results[i].Reagents[j].ID] = make([]uuid.UUID, 0)
			}
			for k := range reagent.ControlResults {
				analysisResultSet.Results[i].Reagents[j].ControlResults[k].ID = reagentMapByAnalysisResultID[result.ID][j].ControlResults[k].ID
				resultRelationsMap[result.ID][analysisResultSet.Results[i].Reagents[j].ID] = append(resultRelationsMap[result.ID][analysisResultSet.Results[i].Reagents[j].ID], analysisResultSet.Results[i].Reagents[j].ControlResults[k].ID)
			}
		}
	}

	analysisResultReagentRelationDAOs := make([]analysisResultReagentRelationDAO, 0)
	reagentControlResultRelationDAOs := make([]reagentControlResultRelationDAO, 0)
	analysisResultControlResultRelationDAOs := make([]analysisResultControlResultRelationDAO, 0)

	commonReagentIds := make([]uuid.UUID, 0)
	commonControlResultIds := make([]uuid.UUID, 0)
	for i := range analysisResultSet.Reagents {
		commonReagentIds = append(commonReagentIds, analysisResultSet.Reagents[i].ID)
	}
	for i := range analysisResultSet.ControlResults {
		commonControlResultIds = append(commonControlResultIds, analysisResultSet.ControlResults[i].ID)
	}

	alreadyCreatedReagentControlRelationMap := make(map[uuid.UUID]map[uuid.UUID]bool)
	alreadyCreatedAnalysisResultControlRelationMap := make(map[uuid.UUID]map[uuid.UUID]bool)
	for _, analysisResult := range analysisResultSet.Results {
		reagentsToLink := make(map[uuid.UUID][]uuid.UUID)
		if _, ok := resultRelationsMap[analysisResult.ID]; ok {
			reagentsToLink = resultRelationsMap[analysisResult.ID]
		} else {
			continue
		}
		for i := range commonReagentIds {
			reagentsToLink[commonReagentIds[i]] = make([]uuid.UUID, 0)
		}
		for reagentID := range reagentsToLink {
			analysisResultReagentRelationDAOs = append(analysisResultReagentRelationDAOs, analysisResultReagentRelationDAO{
				AnalysisResultID: analysisResult.ID,
				ReagentID:        reagentID,
				IsProcessed:      false,
			})
			controlResultsToLink := resultRelationsMap[analysisResult.ID][reagentID]
			controlResultsToLink = append(controlResultsToLink, commonControlResultIds...)
			for _, controlResult := range analysisResult.ControlResults {
				controlResultsToLink = append(controlResultsToLink, controlResult.ID)
			}

			for _, controlResultID := range controlResultsToLink {
				if !alreadyCreatedReagentControlRelationMap[reagentID][controlResultID] {
					if _, ok := alreadyCreatedReagentControlRelationMap[reagentID]; !ok {
						alreadyCreatedReagentControlRelationMap[reagentID] = make(map[uuid.UUID]bool)
					}
					reagentControlResultRelationDAOs = append(reagentControlResultRelationDAOs, reagentControlResultRelationDAO{
						ReagentID:       reagentID,
						ControlResultID: controlResultID,
						IsProcessed:     false,
					})
					alreadyCreatedReagentControlRelationMap[reagentID][controlResultID] = true
				}

				if !alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID][controlResultID] {
					if _, ok := alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID]; !ok {
						alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID] = make(map[uuid.UUID]bool)
					}
					analysisResultControlResultRelationDAOs = append(analysisResultControlResultRelationDAOs, analysisResultControlResultRelationDAO{
						AnalysisResultID: analysisResult.ID,
						ControlResultID:  controlResultID,
						IsProcessed:      false,
					})
					alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID][controlResultID] = true
				}
			}
		}
		if len(reagentsToLink) == 0 {
			controlResultsToLink := make([]uuid.UUID, 0)
			controlResultsToLink = append(controlResultsToLink, commonControlResultIds...)
			for _, controlResult := range analysisResult.ControlResults {
				controlResultsToLink = append(controlResultsToLink, controlResult.ID)
			}
			for _, controlResultID := range controlResultsToLink {
				if !alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID][controlResultID] {
					if _, ok := alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID]; !ok {
						alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID] = make(map[uuid.UUID]bool)
					}
					analysisResultControlResultRelationDAOs = append(analysisResultControlResultRelationDAOs, analysisResultControlResultRelationDAO{
						AnalysisResultID: analysisResult.ID,
						ControlResultID:  controlResultID,
						IsProcessed:      false,
					})
					alreadyCreatedAnalysisResultControlRelationMap[analysisResult.ID][controlResultID] = true
				}
			}
		}
	}

	err = as.analysisRepository.WithTransaction(tx).CreateAnalysisResultReagentRelations(ctx, analysisResultReagentRelationDAOs)
	if err != nil {
		return analysisResultSet, err
	}

	err = as.analysisRepository.WithTransaction(tx).CreateReagentControlResultRelations(ctx, reagentControlResultRelationDAOs)
	if err != nil {
		return analysisResultSet, err
	}

	err = as.analysisRepository.WithTransaction(tx).CreateAnalysisResultControlResultRelations(ctx, analysisResultControlResultRelationDAOs)
	if err != nil {
		return analysisResultSet, err
	}

	return analysisResultSet, nil
}

func (as *analysisService) SetAnalysisResultStatusBasedOnControlResults(ctx context.Context, analysisResult AnalysisResult, commonControlResults []ControlResult, reValidateControlResult bool) (AnalysisResult, error) {
	analysisResult.Status = Preliminary
	if analysisResult.AnalyteMapping.ControlResultRequired {
		controlSampleCodeMap := make(map[string]bool)
		expectedControlSampleCodeMap := make(map[string]bool)
		expectedControlResults, err := as.instrumentRepository.GetExpectedControlResultsForControlValidation(ctx, analysisResult.Instrument.ID, analysisResult.AnalyteMapping.AnalyteID)
		if err != nil {
			return analysisResult, err
		}
		for k := range expectedControlResults {
			expectedControlSampleCodeMap[expectedControlResults[k].SampleCode] = false
		}

		for j := range analysisResult.Reagents {
			for k := range analysisResult.Reagents[j].ControlResults {
				var controlResult ControlResult
				if reValidateControlResult {
					var err error
					controlResult, err = as.SetControlResultIsValidAndExpectedControlResultId(analysisResult.Reagents[j].ControlResults[k])
					if err != nil {
						return analysisResult, err
					}
					analysisResult.Reagents[j].ControlResults[k] = controlResult
				} else {
					controlResult = analysisResult.Reagents[j].ControlResults[k]
				}

				if _, ok := controlSampleCodeMap[controlResult.SampleCode]; !ok {
					controlSampleCodeMap[controlResult.SampleCode] = false
				}
			}
		}

		for j := range analysisResult.ControlResults {
			var controlResult ControlResult
			if reValidateControlResult {
				var err error
				controlResult, err = as.SetControlResultIsValidAndExpectedControlResultId(analysisResult.ControlResults[j])
				if err != nil {
					return analysisResult, err
				}
				analysisResult.ControlResults[j] = controlResult
			} else {
				controlResult = analysisResult.ControlResults[j]
			}

			if _, ok := controlSampleCodeMap[controlResult.SampleCode]; !ok {
				controlSampleCodeMap[controlResult.SampleCode] = false
			}
		}

		for j := range commonControlResults {
			if _, ok := controlSampleCodeMap[commonControlResults[j].SampleCode]; !ok {
				controlSampleCodeMap[commonControlResults[j].SampleCode] = false
			}
		}

		var allExpectedControlHasControlResults = true

		if len(expectedControlSampleCodeMap) == 0 || len(expectedControlSampleCodeMap) != len(controlSampleCodeMap) {
			return analysisResult, nil
		}
		for controlSampleCode := range controlSampleCodeMap {
			for expectedControlSampleCode := range expectedControlSampleCodeMap {
				if controlSampleCode == expectedControlSampleCode {
					controlSampleCodeMap[controlSampleCode] = true
					expectedControlSampleCodeMap[expectedControlSampleCode] = true
					break
				}
			}
			if !controlSampleCodeMap[controlSampleCode] {
				allExpectedControlHasControlResults = false
				break
			}
		}

		if allExpectedControlHasControlResults {
			analysisResult.Status = Final
		}
	} else {
		analysisResult.Status = Final
	}
	return analysisResult, nil
}

func (as *analysisService) SetControlResultIsValidAndExpectedControlResultId(controlResult ControlResult) (ControlResult, error) {
	// Setup default return structure
	controlResult.IsValid = false
	controlResult.IsComparedToExpectedResult = false
	// Search for relevant expected control result
	var expectedControlResultMatch *ExpectedControlResult
	for _, expectedControlResult := range controlResult.AnalyteMapping.ExpectedControlResults {
		if expectedControlResult.SampleCode == controlResult.SampleCode {
			expectedControlResultMatch = &expectedControlResult
			break
		}
	}
	if expectedControlResultMatch == nil {
		// If not found, search again for wildcard matches (a '*' for sample code it can be applied for any sample code)
		for _, expectedControlResult := range controlResult.AnalyteMapping.ExpectedControlResults {
			if expectedControlResult.SampleCode == "*" {
				expectedControlResultMatch = &expectedControlResult
				break
			}
		}
	}
	// If we found any match, we apply the validation
	if expectedControlResultMatch != nil {
		isValid, err := calculateControlResultIsValid(controlResult.Result, *expectedControlResultMatch)
		if err != nil {
			return controlResult, err
		}
		controlResult.IsValid = isValid
		controlResult.ExpectedControlResultId = utils.UUIDToNullUUID(expectedControlResultMatch.ID)
		controlResult.IsComparedToExpectedResult = true
	}
	// Return the updated or default result
	return controlResult, nil
}

func calculateControlResultIsValid(controlResult string, expectedControlResult ExpectedControlResult) (bool, error) {
	switch expectedControlResult.Operator {
	case Equals:
		return controlResult == expectedControlResult.ExpectedValue, nil
	case NotEquals:
		return controlResult != expectedControlResult.ExpectedValue, nil
	case Greater:
		return controlResult > expectedControlResult.ExpectedValue, nil
	case GreaterOrEqual:
		return controlResult >= expectedControlResult.ExpectedValue, nil
	case Less:
		return controlResult < expectedControlResult.ExpectedValue, nil
	case LessOrEqual:
		return controlResult <= expectedControlResult.ExpectedValue, nil
	case InOpenInterval:
		return controlResult >= expectedControlResult.ExpectedValue && controlResult <= *expectedControlResult.ExpectedValue2, nil
	case InClosedInterval:
		return controlResult > expectedControlResult.ExpectedValue && controlResult < *expectedControlResult.ExpectedValue2, nil
	}
	log.Error().Err(ErrUnsupportedExpectedControlResultFound)
	return false, ErrUnsupportedExpectedControlResultFound
}

func (as *analysisService) createReagentsByAnalysisResultID(ctx context.Context, tx db.DbConnection, reagentsByAnalysisResultID map[uuid.UUID][]Reagent) (map[uuid.UUID][]Reagent, error) {
	reagentList := make([]Reagent, 0)
	analysisResultIDsProcessingOrder := make([]uuid.UUID, 0)
	for analysisResultID, reagents := range reagentsByAnalysisResultID {
		for i := range reagents {
			reagentList = append(reagentList, reagents[i])
		}

		analysisResultIDsProcessingOrder = append(analysisResultIDsProcessingOrder, analysisResultID)
	}

	savedReagents, err := as.analysisRepository.WithTransaction(tx).CreateReagentBatch(ctx, reagentList)
	if err != nil {
		return nil, err
	}

	var index = 0
	for _, analysisResultID := range analysisResultIDsProcessingOrder {
		reagents := reagentsByAnalysisResultID[analysisResultID]
		for j := range reagents {
			reagentsByAnalysisResultID[analysisResultID][j] = savedReagents[index]
			index++
		}
	}

	return reagentsByAnalysisResultID, nil
}

func (as *analysisService) CreateControlResultBatch(ctx context.Context, controlResults []StandaloneControlResult) ([]StandaloneControlResult, error) {
	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		return controlResults, err
	}

	controlResults, err = as.createControlResultBatch(ctx, tx, controlResults)
	if err != nil {
		_ = tx.Rollback()
		return controlResults, err
	}

	if err = tx.Commit(); err != nil {
		_ = tx.Rollback()
		return controlResults, err
	}
	return controlResults, nil
}

func (as *analysisService) createControlResultBatch(ctx context.Context, tx db.DbConnection, standaloneControlResults []StandaloneControlResult) ([]StandaloneControlResult, error) {
	crs := make([]ControlResult, len(standaloneControlResults))
	reagents := make([]Reagent, 0)

	var err error
	for i := range standaloneControlResults {
		crs[i], err = as.SetControlResultIsValidAndExpectedControlResultId(standaloneControlResults[i].ControlResult)
		if err != nil {
			_ = tx.Rollback()
			return standaloneControlResults, err
		}
		standaloneControlResults[i].ControlResult = crs[i]
		reagents = append(reagents, standaloneControlResults[i].Reagents...)
	}

	controlResults, err := as.analysisRepository.WithTransaction(tx).CreateControlResultBatch(ctx, crs)
	if err != nil {
		return standaloneControlResults, err
	}

	savedReagents, err := as.analysisRepository.WithTransaction(tx).CreateReagentBatch(ctx, reagents)
	if err != nil {
		return standaloneControlResults, err
	}

	reagentControlResultRelationDAOs := make([]reagentControlResultRelationDAO, 0)
	analysisResultControlResultRelationDAOs := make([]analysisResultControlResultRelationDAO, 0)

	var reagentIndex = 0

	for i := range controlResults {
		standaloneControlResults[i].ID = controlResults[i].ID

		for j := range standaloneControlResults[i].Reagents {
			standaloneControlResults[i].Reagents[j] = savedReagents[reagentIndex]
			reagentControlResultRelationDAOs = append(reagentControlResultRelationDAOs, reagentControlResultRelationDAO{ReagentID: savedReagents[reagentIndex].ID, ControlResultID: controlResults[i].ID, IsProcessed: false})

			reagentIndex++
		}

		for _, resultID := range standaloneControlResults[i].ResultIDs {
			analysisResultControlResultRelationDAOs = append(analysisResultControlResultRelationDAOs, analysisResultControlResultRelationDAO{AnalysisResultID: resultID, ControlResultID: controlResults[i].ID, IsProcessed: false})
		}
	}

	err = as.analysisRepository.WithTransaction(tx).CreateReagentControlResultRelations(ctx, reagentControlResultRelationDAOs)
	if err != nil {
		return standaloneControlResults, err
	}

	err = as.analysisRepository.WithTransaction(tx).CreateAnalysisResultControlResultRelations(ctx, analysisResultControlResultRelationDAOs)
	if err != nil {
		return standaloneControlResults, err
	}

	return standaloneControlResults, nil
}

func (as *analysisService) GetAnalysisResultsByIDsWithRecalculatedStatus(ctx context.Context, analysisResultIDs []uuid.UUID, reValidateControlResult bool) ([]AnalysisResult, error) {
	if len(analysisResultIDs) == 0 {
		return []AnalysisResult{}, nil
	}
	analysisResults, err := as.analysisRepository.GetAnalysisResultsByIDs(ctx, analysisResultIDs)
	if err != nil {
		log.Error().Err(err).Msg("get analysis results by ids failed after saving results")
		return analysisResults, err
	}

	for i := range analysisResults {
		analysisResults[i], err = as.SetAnalysisResultStatusBasedOnControlResults(ctx, analysisResults[i], nil, reValidateControlResult)
		if err != nil {
			return analysisResults, err
		}
	}

	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		log.Error().Err(err).Msg(msgFailedToCreateTransaction)
		return make([]AnalysisResult, 0), err
	}

	err = as.analysisRepository.WithTransaction(tx).UpdateStatusAnalysisResultsBatch(ctx, analysisResults)
	if err != nil {
		_ = tx.Rollback()
		return analysisResults, err
	}
	if err = tx.Commit(); err != nil {
		_ = tx.Rollback()
		return analysisResults, err
	}
	return analysisResults, nil
}

func (as *analysisService) ValidateAndUpdatingExistingControlResults(ctx context.Context, analyteMappingIds []uuid.UUID) error {
	controlResults, err := as.analysisRepository.GetControlResultsToValidate(ctx, analyteMappingIds)
	if err != nil {
		return err
	}

	if len(controlResults) == 0 {
		return nil
	}

	updatedControlResultIds := make([]uuid.UUID, 0)
	for i := range controlResults {
		cr, err := as.SetControlResultIsValidAndExpectedControlResultId(controlResults[i])
		if err == nil {
			controlResults[i] = cr
			updatedControlResultIds = append(updatedControlResultIds, controlResults[i].ID)
		}
	}

	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		log.Error().Err(err).Msg(msgFailedToCreateTransaction)
		return err
	}

	err = as.analysisRepository.WithTransaction(tx).UpdateControlResultBatchWithExpectedControl(ctx, controlResults)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if err = tx.Commit(); err != nil {
		_ = tx.Rollback()
		return err
	}

	as.manager.SendControlResultIdsToAnalysisResultStatusRecalculation(updatedControlResultIds)

	return nil
}

func (as *analysisService) AnalysisResultStatusRecalculationAndSendForProcessingIfFinal(ctx context.Context, controlResultIds []uuid.UUID) error {
	analysisResultIds, err := as.analysisRepository.GetAnalysisResultIdsForStatusRecalculationByControlIds(ctx, controlResultIds)
	if err != nil {
		return err
	}

	updatedAnalysisResults, err := as.GetAnalysisResultsByIDsWithRecalculatedStatus(ctx, analysisResultIds, false)
	if err != nil {
		return err
	}

	updatedAnalysisResults = as.ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents(AnalysisResultSet{Results: updatedAnalysisResults})

	go func(analysisResults []AnalysisResult) {
		for i := range analysisResults {
			analyteRequests, err := as.analysisRepository.GetAnalysisRequestsBySampleCodeAndAnalyteID(ctx, analysisResults[i].SampleCode, analysisResults[i].AnalyteMapping.AnalyteID)
			if err != nil {
				log.Error().Err(err).Msg("get analysis requests by sample code and analyteID failed after saving results for resubmitting analysis results after recalculated status")
				return
			}

			for j := range analyteRequests {
				analysisResults[i].AnalysisRequest = analyteRequests[j]
				as.manager.SendResultForProcessing(analysisResults[i])
			}
		}
	}(updatedAnalysisResults)

	return nil
}

func (as *analysisService) QueueAnalysisResults(ctx context.Context, results []AnalysisResult) error {
	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		log.Error().Err(err).Msg(msgFailedToCreateTransaction)
		return err
	}

	_, err = as.analysisRepository.WithTransaction(tx).CreateAnalysisResultQueueItem(ctx, results)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	analysisResultIDsToMarkAsProcessed := make([]uuid.UUID, 0)
	controlResultReagentRelationsToMarkAsProcessed := make(map[uuid.UUID][]uuid.UUID)
	controlResultAnalysisResultRelationsToMarkAsProcessed := make(map[uuid.UUID][]uuid.UUID)
	reagentAnalysisResulRelationsToMarkAsProcessed := make(map[uuid.UUID][]uuid.UUID)

	for _, result := range results {
		analysisResultIDsToMarkAsProcessed = append(analysisResultIDsToMarkAsProcessed, result.ID)

		for _, reagent := range result.Reagents {
			reagentAnalysisResulRelationsToMarkAsProcessed[reagent.ID] = append(reagentAnalysisResulRelationsToMarkAsProcessed[reagent.ID], result.ID)

			for _, controlResult := range reagent.ControlResults {
				controlResultReagentRelationsToMarkAsProcessed[controlResult.ID] = append(controlResultReagentRelationsToMarkAsProcessed[controlResult.ID], reagent.ID)
				controlResultAnalysisResultRelationsToMarkAsProcessed[controlResult.ID] = append(controlResultAnalysisResultRelationsToMarkAsProcessed[controlResult.ID], result.ID)
			}

			for _, controlResultID := range reagent.ControlResultIDs {
				controlResultReagentRelationsToMarkAsProcessed[controlResultID] = append(controlResultReagentRelationsToMarkAsProcessed[controlResultID], reagent.ID)
				controlResultAnalysisResultRelationsToMarkAsProcessed[controlResultID] = append(controlResultAnalysisResultRelationsToMarkAsProcessed[controlResultID], result.ID)
			}
		}

		for _, reagentReference := range result.ReagentReferences {
			reagentAnalysisResulRelationsToMarkAsProcessed[reagentReference.ReagentID] = append(reagentAnalysisResulRelationsToMarkAsProcessed[reagentReference.ReagentID], result.ID)

			for _, controlResult := range reagentReference.ControlResults {
				controlResultReagentRelationsToMarkAsProcessed[controlResult.ID] = append(controlResultReagentRelationsToMarkAsProcessed[controlResult.ID], reagentReference.ReagentID)
				controlResultAnalysisResultRelationsToMarkAsProcessed[controlResult.ID] = append(controlResultAnalysisResultRelationsToMarkAsProcessed[controlResult.ID], result.ID)
			}

			for _, controlResultID := range reagentReference.ControlResultIDs {
				controlResultReagentRelationsToMarkAsProcessed[controlResultID] = append(controlResultReagentRelationsToMarkAsProcessed[controlResultID], reagentReference.ReagentID)
				controlResultAnalysisResultRelationsToMarkAsProcessed[controlResultID] = append(controlResultAnalysisResultRelationsToMarkAsProcessed[controlResultID], result.ID)
			}
		}
	}

	for controlResultID, reagentIDs := range controlResultReagentRelationsToMarkAsProcessed {
		err = as.analysisRepository.WithTransaction(tx).MarkReagentControlResultRelationsAsProcessed(ctx, controlResultID, reagentIDs)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	for controlResultID, analysisResultIDs := range controlResultAnalysisResultRelationsToMarkAsProcessed {
		err = as.analysisRepository.WithTransaction(tx).MarkAnalysisResultControlResultRelationsAsProcessed(ctx, controlResultID, analysisResultIDs)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	for reagentID, analysisResultIDs := range reagentAnalysisResulRelationsToMarkAsProcessed {
		err = as.analysisRepository.WithTransaction(tx).MarkReagentAnalysisResultRelationsAsProcessed(ctx, reagentID, analysisResultIDs)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	err = as.analysisRepository.WithTransaction(tx).MarkAnalysisResultsAsProcessed(ctx, analysisResultIDsToMarkAsProcessed)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	err = tx.Commit()
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	return nil
}

func (as *analysisService) QueueControlResults(ctx context.Context, standaloneControlResults []StandaloneControlResult) error {
	tx, err := as.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		log.Error().Err(err).Msg(msgFailedToCreateTransaction)
		return err
	}

	_, err = as.analysisRepository.WithTransaction(tx).CreateControlResultQueueItem(ctx, standaloneControlResults)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	controlResultReagentRelationsToMarkAsProcessed := make(map[uuid.UUID][]uuid.UUID)

	for _, standaloneControlResult := range standaloneControlResults {
		for _, reagent := range standaloneControlResult.Reagents {
			controlResultReagentRelationsToMarkAsProcessed[standaloneControlResult.ControlResult.ID] = append(controlResultReagentRelationsToMarkAsProcessed[standaloneControlResult.ControlResult.ID], reagent.ID)
		}
	}

	for controlResultID, reagentIDs := range controlResultReagentRelationsToMarkAsProcessed {
		err = as.analysisRepository.WithTransaction(tx).MarkReagentControlResultRelationsAsProcessed(ctx, controlResultID, reagentIDs)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
	}

	err = tx.Commit()
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	return nil
}

func (as *analysisService) RetransmitResult(ctx context.Context, resultID uuid.UUID) error {
	analysisResult, err := as.analysisRepository.GetAnalysisResultByCerberusID(ctx, resultID, true)
	if err != nil {
		return err
	}

	as.manager.SendResultForProcessing(analysisResult)

	return nil
}

const stuckImageBatchSize = 500

func (as *analysisService) ProcessStuckImagesToDEA(ctx context.Context) {
	stuckImageIDs, err := as.analysisRepository.GetStuckImageIDsForDEA(ctx)
	if err != nil {
		return
	}

	if len(stuckImageIDs) == 0 {
		return
	}

	_ = utils.Partition(len(stuckImageIDs), stuckImageBatchSize, func(low int, high int) error {
		imageDAOs, err := as.analysisRepository.GetImagesForDEAUploadByIDs(ctx, stuckImageIDs[low:high])
		if err != nil {
			return err
		}
		images := make([]*Image, len(imageDAOs))
		for i := range imageDAOs {
			images[i] = &Image{
				ID:         imageDAOs[i].ID,
				ImageBytes: imageDAOs[i].ImageBytes,
				Name:       imageDAOs[i].Name,
			}
		}

		deaImageIDs, err := as.deaClient.UploadImages(images)
		if err != nil {
			_ = as.analysisRepository.IncreaseImageUploadRetryCount(ctx, stuckImageIDs[low:high], err.Error())
			return err

		}
		for i := range deaImageIDs {
			_ = as.analysisRepository.SaveDEAImageID(ctx, images[i].ID, deaImageIDs[i])
		}

		return nil
	})
}

func (as *analysisService) ProcessStuckImagesToCerberus(ctx context.Context) {
	stuckImageIDs, err := as.analysisRepository.GetStuckImageIDsForCerberus(ctx)
	if err != nil {
		return
	}

	if len(stuckImageIDs) == 0 {
		return
	}

	_ = utils.Partition(len(stuckImageIDs), stuckImageBatchSize, func(low int, high int) error {
		imageDAOs, err := as.analysisRepository.GetImagesForCerberusSyncByIDs(ctx, stuckImageIDs[low:high])
		if err != nil {
			return err
		}

		imageTOs := make([]WorkItemResultImageTO, 0)

		for i := range imageDAOs {
			imageTO := WorkItemResultImageTO{
				WorkItemID: imageDAOs[i].WorkItemID,
				Image: ImageTO{
					ID:   imageDAOs[i].DeaImageID,
					Name: imageDAOs[i].Name,
				},
			}

			if imageDAOs[i].ChannelID.Valid {
				imageTO.ChannelID = &imageDAOs[i].ChannelID.UUID
			}

			if imageDAOs[i].YieldedAt.Valid {
				imageTO.ResultYieldDateTime = &imageDAOs[i].YieldedAt.Time
			}

			if imageDAOs[i].Description.Valid {
				imageTO.Image.Description = &imageDAOs[i].Description.String
			}

			imageTOs = append(imageTOs, imageTO)
		}

		err = as.cerberusClient.SendAnalysisResultImageBatch(imageTOs)
		if err != nil {
			return err
		}

		_ = as.analysisRepository.MarkImagesAsSyncedToCerberus(ctx, stuckImageIDs[low:high])

		return nil
	})
}

func (as *analysisService) SaveCerberusIDsForAnalysisResultBatchItems(ctx context.Context, analysisResults []AnalysisResultBatchItemInfo) {
	for _, analysisResult := range analysisResults {
		if len(analysisResult.ErrorMessage) != 0 {
			log.Warn().Msgf("Possible error happened in Cerberus at saving AnalysisResult with ID: %s Error: %s", analysisResult.AnalysisResult.ID.String(), analysisResult.ErrorMessage)
		}
		if analysisResult.CerberusAnalysisResultID != nil {
			_ = as.analysisRepository.SaveCerberusIDForAnalysisResult(ctx, analysisResult.AnalysisResult.ID, *analysisResult.CerberusAnalysisResultID)
		}
	}
}

func (as *analysisService) SaveCerberusIDsForControlResultBatchItems(ctx context.Context, controlResults []ResultBatchItem) {
	for _, controlResult := range controlResults {
		if len(controlResult.ErrorMessage) != 0 {
			log.Warn().Msgf("Possible error happened in Cerberus at saving ControlResult with ID: %s Error: %s", controlResult.ID.String(), controlResult.ErrorMessage)
		}
		if controlResult.ID != nil && controlResult.CerberusID != nil {
			_ = as.analysisRepository.SaveCerberusIDForControlResult(ctx, *controlResult.ID, *controlResult.CerberusID)
		}
	}
}

func (as *analysisService) SaveCerberusIDsForReagentBatchItems(ctx context.Context, reagents []ResultBatchItem) {
	for _, reagent := range reagents {
		if len(reagent.ErrorMessage) != 0 {
			log.Warn().Msgf("Possible error happened in Cerberus at saving Reagent with ID: %s Error: %s", reagent.ID.String(), reagent.ErrorMessage)
		}
		if reagent.ID != nil && reagent.CerberusID != nil {
			_ = as.analysisRepository.SaveCerberusIDForReagent(ctx, *reagent.ID, *reagent.CerberusID)
		}
	}
}

func (as *analysisService) GetAnalysisResultIDsNotSavedIntoCerberusByAnalysisResultIDMap(ctx context.Context, analysisResultIDMap map[uuid.UUID]interface{}) (map[uuid.UUID]interface{}, error) {
	analysisResultIDs := make([]uuid.UUID, 0)
	analysisResultIDMapNotSentToCerberus := make(map[uuid.UUID]interface{})
	for analysisResultID := range analysisResultIDMap {
		analysisResultIDs = append(analysisResultIDs, analysisResultID)
	}
	analysisResultIDsNotSentToCerberus, err := as.analysisRepository.GetAnalysisResultIDsNotSavedIntoCerberusByAnalysisResultIDs(ctx, analysisResultIDs)
	if err != nil {
		return analysisResultIDMapNotSentToCerberus, err
	}

	for i := range analysisResultIDsNotSentToCerberus {
		analysisResultIDMapNotSentToCerberus[analysisResultIDsNotSentToCerberus[i]] = nil
	}

	return analysisResultIDMapNotSentToCerberus, nil
}

func (as *analysisService) GetAnalysisResultsBySampleCodes(ctx context.Context, sampleCodes []string, cutoffDays int) (map[string][]AnalysisResult, error) {
	analysisResultsBySampleCodes, err := as.analysisRepository.GetAnalysisResultsBySampleCodes(ctx, sampleCodes, cutoffDays)
	if err != nil {
		return analysisResultsBySampleCodes, err
	}
	analyteMappingIDsMap := make(map[uuid.UUID]interface{})
	analyteMappingIDs := make([]uuid.UUID, 0)
	for _, results := range analysisResultsBySampleCodes {
		for _, result := range results {
			if _, ok := analyteMappingIDsMap[result.AnalyteMapping.ID]; !ok {
				analyteMappingIDsMap[result.AnalyteMapping.ID] = nil
				analyteMappingIDs = append(analyteMappingIDs, result.AnalyteMapping.ID)
			}
		}
	}
	analyteMappings, err := as.instrumentRepository.GetAnalyteMappingsByIDs(ctx, analyteMappingIDs)
	if err != nil {
		return analysisResultsBySampleCodes, err
	}
	for sampleCode, results := range analysisResultsBySampleCodes {
		for i := range results {
			mapping, ok := analyteMappings[results[i].AnalyteMapping.ID]
			if ok {
				analysisResultsBySampleCodes[sampleCode][i].AnalyteMapping = mapping
			}
		}
	}

	return analysisResultsBySampleCodes, nil
}
