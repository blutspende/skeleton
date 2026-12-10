package skeleton

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/blutspende/bloodlab-common/db"
	"github.com/blutspende/bloodlab-common/instrumentenum"
	"github.com/blutspende/bloodlab-common/utils"
	"github.com/blutspende/skeleton/config"
	"github.com/blutspende/skeleton/migrator"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/rs/zerolog/log"
)

type skeleton struct {
	ctx                                        context.Context
	config                                     config.Configuration
	postgres                                   db.Postgres
	dbConn                                     db.DbConnection
	dbSchema                                   string
	migrator                                   migrator.SkeletonMigrator
	analysisRepository                         AnalysisRepository
	analysisService                            AnalysisService
	instrumentService                          InstrumentService
	consoleLogService                          ConsoleLogService
	sortingRuleService                         SortingRuleService
	messageService                             MessageService
	resultsBuffer                              []AnalysisResult
	resultBatchesChan                          chan []AnalysisResult
	controlResultsBuffer                       []StandaloneControlResult
	controlResultBatchesChan                   chan []StandaloneControlResult
	analysisResultIDsFromControlResult         chan []uuid.UUID
	controlValidationAnalyteMappingsBuffer     []uuid.UUID
	controlValidationAnalyteMappingBatchesChan chan []uuid.UUID
	analysisResultStatusControlIdsBuffer       []uuid.UUID
	analysisResultStatusControlIdBatchesChan   chan []uuid.UUID
	cerberusClient                             CerberusClient
	longPollClient                             LongPollClient
	deaClient                                  DeaClientV1
	manager                                    Manager
	serviceName                                string
	displayName                                string
	extraValueKeys                             []string
	reagentManufacturers                       []string
	unprocessedHandlingWaitGroup               sync.WaitGroup
	encodings                                  []string
	protocols                                  []SupportedProtocol
	cutoffTime                                 time.Time
}

const waitGroupSize = 4

func (s *skeleton) SetCallbackHandler(eventHandler SkeletonCallbackHandlerV1) {
	s.manager.SetCallbackHandler(eventHandler)
}
func (s *skeleton) GetCallbackHandler() SkeletonCallbackHandlerV1 {
	return s.manager.GetCallbackHandler()
}

func (s *skeleton) Log(instrumentID uuid.UUID, msg string) {
	log.Info().Interface("instrumentId", instrumentID).Msg(msg)
	s.consoleLogService.Info(instrumentID, "[GENERAL]", msg)
}

func (s *skeleton) LogError(instrumentID uuid.UUID, err error) {
	log.Error().Interface("instrumentId", instrumentID).Err(err).Msg("")
	s.consoleLogService.Error(instrumentID, "[GENERAL]", err.Error())
}

func (s *skeleton) LogDebug(instrumentID uuid.UUID, msg string) {
	log.Debug().Interface("instrumentId", instrumentID).Msg(msg)
	s.consoleLogService.Debug(instrumentID, "[GENERAL]", msg)
}

func (s *skeleton) GetAnalysisRequestsBySampleCode(ctx context.Context, sampleCode string, allowResending, allowDeleted bool) ([]AnalysisRequest, error) {
	analysisRequests, err := s.analysisRepository.GetAnalysisRequestsBySampleCodes(ctx, []string{sampleCode}, allowResending, allowDeleted)
	if err != nil {
		return []AnalysisRequest{}, err
	}

	return analysisRequests[sampleCode], nil
}

func (s *skeleton) GetAnalysisRequestsBySampleCodes(ctx context.Context, sampleCodes []string, allowResending, allowDeleted bool) (map[string][]AnalysisRequest, error) {
	analysisRequests, err := s.analysisRepository.GetAnalysisRequestsBySampleCodes(ctx, sampleCodes, allowResending, allowDeleted)
	if err != nil {
		return map[string][]AnalysisRequest{}, err
	}

	return analysisRequests, nil
}

func (s *skeleton) GetAnalysisRequestExtraValues(ctx context.Context, analysisRequestID uuid.UUID) (map[string]string, error) {
	return s.analysisRepository.GetAnalysisRequestExtraValuesByAnalysisRequestID(ctx, analysisRequestID)
}

func (s *skeleton) SaveAnalysisRequestsInstrumentTransmissions(ctx context.Context, analysisRequestIDs []uuid.UUID, instrumentID uuid.UUID) error {
	tx, err := s.analysisRepository.CreateTransaction(ctx)
	if err != nil {
		return err
	}
	err = s.analysisRepository.WithTransaction(tx).IncreaseSentToInstrumentCounter(ctx, analysisRequestIDs)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	err = s.analysisRepository.WithTransaction(tx).SaveAnalysisRequestsInstrumentTransmissions(ctx, analysisRequestIDs, instrumentID)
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

func (s *skeleton) SubmitAnalysisResultBatch(ctx context.Context, resultBatch AnalysisResultSet) error {
	s.unprocessedHandlingWaitGroup.Wait()

	savedAnalysisResults, err := s.analysisService.CreateAnalysisResultsBatch(ctx, resultBatch)
	if err != nil {
		return err
	}

	go func(analysisResults []AnalysisResult) {
		for i := range analysisResults {
			analysisResults[i].ControlResultIDs = make([]uuid.UUID, 0)
			err := s.saveImages(ctx, &analysisResults[i])
			if err != nil {
				log.Error().Err(err).Str("analysisResultID", analysisResults[i].ID.String()).Msg("save images of analysis result failed")
			}

			notSentControlResults := make([]ControlResult, 0)
			for j, controlResult := range analysisResults[i].ControlResults {
				if controlResult.CerberusID.Valid {
					analysisResults[i].ControlResultIDs = append(analysisResults[i].ControlResultIDs, analysisResults[i].ControlResults[j].ID)
				} else {
					err := s.SaveControlResultImages(ctx, &analysisResults[i].ControlResults[j])
					if err != nil {
						log.Error().Err(err).Str("controlResultID", analysisResults[i].ControlResults[j].ID.String()).Msg("save images of control result failed")
					}
					notSentControlResults = append(notSentControlResults, analysisResults[i].ControlResults[j])
				}
			}
			analysisResults[i].ControlResults = notSentControlResults

			for j, reagent := range analysisResults[i].Reagents {
				notSentControlResults = make([]ControlResult, 0)
				for k, controlResult := range reagent.ControlResults {
					if controlResult.CerberusID.Valid {
						analysisResults[i].ControlResultIDs = append(analysisResults[i].ControlResultIDs, analysisResults[i].Reagents[j].ControlResults[k].ID)
					} else {
						err := s.SaveControlResultImages(ctx, &analysisResults[i].Reagents[j].ControlResults[k])
						if err != nil {
							log.Error().Err(err).Str("controlResultID", analysisResults[i].Reagents[j].ControlResults[k].ID.String()).Msg("save images of control result failed")
						}
						notSentControlResults = append(notSentControlResults, analysisResults[i].Reagents[j].ControlResults[k])
					}
				}
				analysisResults[i].Reagents[j].ControlResults = notSentControlResults
			}

			analyteRequests, err := s.analysisRepository.GetAnalysisRequestsBySampleCodeAndAnalyteID(ctx, analysisResults[i].SampleCode, analysisResults[i].AnalyteMapping.AnalyteID)
			if err != nil {
				log.Error().Err(err).Msg("get analysis requests by sample code and analyteID failed after saving results")
				return
			}

			for j := range analyteRequests {
				analysisResults[i].AnalysisRequest = analyteRequests[j]
				s.manager.SendResultForProcessing(analysisResults[i])
			}
		}
	}(savedAnalysisResults)

	return nil
}

func (s *skeleton) SubmitControlResults(ctx context.Context, standaloneControlResults []StandaloneControlResult) error {
	s.unprocessedHandlingWaitGroup.Wait()
	for i := range standaloneControlResults {
		if standaloneControlResults[i].AnalyteMapping.ID == uuid.Nil {
			return fmt.Errorf("invalid analyte mapping ID at index %d", i)
		}
		if standaloneControlResults[i].InstrumentID == uuid.Nil {
			return fmt.Errorf("invalid instrumentID at index %d", i)
		}
		for j, reagent := range standaloneControlResults[i].Reagents {
			if reagent.Type != instrumentenum.ReagentTypeStandard && reagent.Type != instrumentenum.ReagentTypeDiluent {
				return fmt.Errorf("invalid reagent type at index %d in control result at index %d", j, i)
			}
		}

		err := s.SaveControlResultImages(ctx, &standaloneControlResults[i].ControlResult)
		if err != nil {
			log.Error().Err(err).Str("controlResultID", standaloneControlResults[i].ControlResult.ID.String()).Msg("save images of control result failed")
		}
	}
	var err error
	standaloneControlResults, err = s.analysisService.CreateControlResultBatch(ctx, standaloneControlResults)
	if err != nil {
		return err
	}

	go func(controlResults []StandaloneControlResult) {
		for i := range controlResults {
			s.manager.SendControlResultForProcessing(controlResults[i])
		}
	}(standaloneControlResults)

	return nil
}

func (s *skeleton) saveImages(ctx context.Context, resultData *AnalysisResult) error {
	if resultData == nil {
		return nil
	}
	imagePtrs := make([]*Image, 0)
	imageDaos := make([]imageDAO, 0)
	for i := range resultData.Images {
		if !strings.HasSuffix(resultData.Images[i].Name, ".jpg") && !strings.HasSuffix(resultData.Images[i].Name, ".png") {
			resultData.Images[i].Name += ".jpg"
		}
		imageDao := imageDAO{
			AnalysisResultID: resultData.ID,
			Name:             resultData.Images[i].Name,
		}
		if resultData.Images[i].Description != nil && len(*resultData.Images[i].Description) > 0 {
			imageDao.Description = sql.NullString{
				String: *resultData.Images[i].Description,
				Valid:  true,
			}
		}
		imagePtrs = append(imagePtrs, &resultData.Images[i])
		imageDaos = append(imageDaos, imageDao)
	}
	for i := range resultData.ChannelResults {
		for j := range resultData.ChannelResults[i].Images {
			resultData.ChannelResults[i].Images[j].Name = fmt.Sprintf("%s_chres_%d_%d.jpg", resultData.ID.String(), i, j)
			imageDao := imageDAO{
				AnalysisResultID: resultData.ID,
				ChannelResultID: uuid.NullUUID{
					UUID:  resultData.ChannelResults[i].ID,
					Valid: true,
				},
				Name: resultData.ChannelResults[i].Images[j].Name,
			}
			if resultData.ChannelResults[i].Images[j].Description != nil && len(*resultData.ChannelResults[i].Images[j].Description) > 0 {
				imageDao.Description = sql.NullString{
					String: *resultData.ChannelResults[i].Images[j].Description,
					Valid:  true,
				}
			}

			imagePtrs = append(imagePtrs, &resultData.ChannelResults[i].Images[j])
			imageDaos = append(imageDaos, imageDao)
		}
	}

	err := utils.Partition(len(imagePtrs), imageBatchSize, func(low int, high int) error {
		deaIDs, err := s.deaClient.UploadImages(imagePtrs[low:high])
		if err != nil {
			for i := range imageDaos[low:high] {
				imageDaos[low:high][i].ImageBytes = imagePtrs[low:high][i].ImageBytes
				imageDaos[low:high][i].UploadError = sql.NullString{
					String: err.Error(),
					Valid:  true,
				}
			}
			log.Error().Err(err).Interface("analysisResultID", resultData.ID).Msg("upload images to dea failed")
		} else {
			uploadTs := time.Now().UTC()
			for i := range deaIDs {
				imageDaos[low:high][i].DeaImageID = uuid.NullUUID{
					UUID:  deaIDs[i],
					Valid: true,
				}
				imageDaos[low:high][i].UploadedToDeaAt = sql.NullTime{
					Time:  uploadTs,
					Valid: true,
				}
			}
		}
		ids, err := s.analysisRepository.SaveImages(ctx, imageDaos[low:high])
		if err != nil {
			return err
		}
		for i := range ids {
			imagePtrs[low:high][i].ID = ids[i]
			imagePtrs[low:high][i].DeaImageID = imageDaos[low:high][i].DeaImageID
		}
		return nil
	})

	return err
}

func (s *skeleton) SaveControlResultImages(ctx context.Context, controlResult *ControlResult) error {
	if controlResult == nil {
		return nil
	}
	imageDaos := make([]controlResultImageDAO, 0)
	imagePtrs := make([]*Image, 0)
	for i := range controlResult.ChannelResults {
		for j := range controlResult.ChannelResults[i].Images {
			controlResult.ChannelResults[i].Images[j].Name = fmt.Sprintf("%s_control_chres_%d_%d.jpg", controlResult.ID.String(), i, j)
			imageDao := controlResultImageDAO{
				ControlResultId: controlResult.ID,
				ChannelResultID: uuid.NullUUID{
					UUID:  controlResult.ChannelResults[i].ID,
					Valid: true,
				},
				Name: controlResult.ChannelResults[i].Images[j].Name,
			}
			if controlResult.ChannelResults[i].Images[j].Description != nil && len(*controlResult.ChannelResults[i].Images[j].Description) > 0 {
				imageDao.Description = sql.NullString{
					String: *controlResult.ChannelResults[i].Images[j].Description,
					Valid:  true,
				}
			}
			imageDaos = append(imageDaos, imageDao)
			imagePtrs = append(imagePtrs, &controlResult.ChannelResults[i].Images[j])
		}
	}
	err := utils.Partition(len(imagePtrs), imageBatchSize, func(low int, high int) error {
		deaIDs, err := s.deaClient.UploadImages(imagePtrs[low:high])
		if err != nil {
			for i := range imageDaos[low:high] {
				imageDaos[low:high][i].ImageBytes = imagePtrs[low:high][i].ImageBytes
				imageDaos[low:high][i].UploadError = sql.NullString{
					String: err.Error(),
					Valid:  true,
				}
			}
			log.Error().
				Err(err).
				Str("controlResultID", controlResult.ID.String()).
				Msg("upload images to dea failed")
		} else {
			uploadTs := time.Now().UTC()
			for i := range deaIDs {
				imageDaos[low:high][i].DeaImageID = uuid.NullUUID{
					UUID:  deaIDs[i],
					Valid: true,
				}
				imageDaos[low:high][i].UploadedToDeaAt = sql.NullTime{
					Time:  uploadTs,
					Valid: true,
				}
			}
		}
		ids, err := s.analysisRepository.SaveControlResultImages(ctx, imageDaos[low:high])
		if err != nil {
			return err
		}
		for i := range ids {
			imagePtrs[low:high][i].ID = ids[i]
			imagePtrs[low:high][i].DeaImageID = imageDaos[low:high][i].DeaImageID
		}
		return nil
	})
	return err
}

func (s *skeleton) GetAnalysisResultIdsWithoutControlByReagent(ctx context.Context, controlResult ControlResult, reagent Reagent) ([]uuid.UUID, error) {
	return s.analysisRepository.GetAnalysisResultIdsWithoutControlByReagent(ctx, controlResult, reagent, s.config.AnalysisResultWithoutControlSearchDays)
}

func (s *skeleton) GetAnalysisResultIdsWhereLastestControlIsInvalid(ctx context.Context, controlResult ControlResult, reagent Reagent) ([]uuid.UUID, error) {
	return s.analysisRepository.GetAnalysisResultIdsWhereLastestControlIsInvalid(ctx, controlResult, reagent, s.config.AnalysisResultWithInvalidControlSearchDays)
}

func (s *skeleton) GetLatestControlResultsByReagent(ctx context.Context, reagent Reagent, resultYieldTime *time.Time, analyteMapping AnalyteMapping, instrumentId uuid.UUID, instrumentModule *string) ([]ControlResult, error) {
	return s.analysisRepository.GetLatestControlResultsByReagent(ctx, reagent, resultYieldTime, analyteMapping, instrumentId, instrumentModule, s.config.ControlResultSearchDays)
}

func (s *skeleton) GetInstrument(ctx context.Context, instrumentID uuid.UUID) (Instrument, error) {
	return s.instrumentService.GetInstrumentByID(ctx, nil, instrumentID, false)
}

func (s *skeleton) GetInstrumentByIP(ctx context.Context, ip string) (Instrument, error) {
	return s.instrumentService.GetInstrumentByIP(ctx, ip)
}

func (s *skeleton) GetInstruments(ctx context.Context) ([]Instrument, error) {
	return s.instrumentService.GetInstruments(ctx)
}

func (s *skeleton) GetSortingTarget(ctx context.Context, instrumentIP string, sampleCode string, programme string) (string, error) {
	instrument, err := s.GetInstrumentByIP(ctx, instrumentIP)
	if err != nil {
		log.Error().Err(err).Str("instrumentIP", instrumentIP).Str("sampleCode", sampleCode).Msg("failed to get sorting target")
		return "", err
	}

	sortingRules, err := s.sortingRuleService.GetByInstrumentIDAndProgramme(ctx, instrument.ID, programme)
	if err != nil {
		log.Error().Err(err).Str("instrumentIP", instrumentIP).Str("sampleCode", sampleCode).Msg("failed to get sorting target")
		return "", err
	}

	analysisRequests, err := s.GetAnalysisRequestsBySampleCode(ctx, sampleCode, true, false)
	if len(analysisRequests) == 0 {
		analysisRequests = []AnalysisRequest{
			{SampleCode: sampleCode},
		}
	} else {
		extraValuesMap, err := s.GetAnalysisRequestExtraValues(ctx, analysisRequests[0].ID)
		if err != nil {
			log.Error().Err(err).Send()
		}
		for i := range analysisRequests {
			for key, value := range extraValuesMap {
				analysisRequests[i].ExtraValues = append(analysisRequests[i].ExtraValues, ExtraValue{
					Key:   key,
					Value: value,
				})
			}
		}
	}
	var appliedTargets []string
	sampleSequenceNumber := 1
	targetsLoaded := false
	sampleSequenceNumberLoaded := false
	for i := range sortingRules {
		if !targetsLoaded && ConditionHasOperator(sortingRules[i].Condition, TargetApplied, TargetNotApplied) {
			appliedTargets, err = s.sortingRuleService.GetAppliedSortingRuleTargets(ctx, instrument.ID, programme, analysisRequests[0])
			if err == nil {
				targetsLoaded = true
			}
		}

		if !sampleSequenceNumberLoaded && ConditionHasOperator(sortingRules[i].Condition, IsNthSample) {
			sampleSequenceNumber, err = s.sortingRuleService.GetSampleSequenceNumber(ctx, sampleCode)
			if err == nil {
				sampleSequenceNumberLoaded = true
			}
		}
		target, err := GetSortingTargetForAnalysisRequestAndCondition(analysisRequests, sortingRules[i], appliedTargets, sampleSequenceNumber)
		if err != nil {
			continue
		}
		return target, nil
	}

	return "", fmt.Errorf("no target found")
}

func (s *skeleton) MarkSortingTargetAsApplied(ctx context.Context, instrumentIP, sampleCode, programme, target string) error {
	instrument, err := s.GetInstrumentByIP(ctx, instrumentIP)
	if err != nil {
		return err
	}
	analysisRequestsBySampleCode, err := s.GetAnalysisRequestsBySampleCodes(ctx, []string{sampleCode}, true, false)
	if err != nil {
		return err
	}
	var validUntil time.Time
	analysisRequests := analysisRequestsBySampleCode[sampleCode]
	if len(analysisRequests) == 0 {
		validUntil = time.Now().UTC().AddDate(0, 3, 0)
	} else {
		validUntil = analysisRequests[0].ValidUntilTime
	}
	return s.sortingRuleService.ApplySortingRuleTarget(ctx, instrument.ID, programme, sampleCode, target, validUntil)
}

func (s *skeleton) FindAnalyteByManufacturerTestCode(instrument Instrument, testCode string) AnalyteMapping {
	return AnalyteMapping{}
}

func (s *skeleton) FindResultMapping(searchValue string, mapping []ResultMapping) (string, error) {
	return "", nil
}

func (s *skeleton) FindResultEntities(ctx context.Context, InstrumentID uuid.UUID, sampleCode string, ManufacturerTestCode string) (Instrument, []AnalysisRequest, AnalyteMapping, error) {
	instrument, err := s.GetInstrument(ctx, InstrumentID)
	if err != nil {
		return Instrument{}, []AnalysisRequest{}, AnalyteMapping{}, err
	}

	var analyteMapping AnalyteMapping
	for _, mapping := range instrument.AnalyteMappings {
		if mapping.InstrumentAnalyte == ManufacturerTestCode {
			analyteMapping = mapping
			break
		}
	}

	allAnalysisRequests, err := s.GetAnalysisRequestsBySampleCode(ctx, sampleCode, true, false) // if there are none, that shouldnt be an error but an empty array
	if err != nil {
		return Instrument{}, []AnalysisRequest{}, AnalyteMapping{}, err
	}

	analysisRequests := make([]AnalysisRequest, 0)
	for _, ar := range allAnalysisRequests {
		if ar.AnalyteID == analyteMapping.AnalyteID {
			analysisRequests = append(analysisRequests, ar)
		}
	}

	return instrument, analysisRequests, analyteMapping, nil
}

func (s *skeleton) RegisterManufacturerTests(ctx context.Context, manufacturerTests []SupportedManufacturerTests, sendToCerberus bool) error {
	err := s.instrumentService.UpsertManufacturerTests(ctx, manufacturerTests)
	if err != nil {
		return err
	}

	if sendToCerberus {
		err = s.cerberusClient.RegisterManufacturerTests(s.serviceName, convertSupportedManufacturerTestsToSupportedManufacturerTestTOs(manufacturerTests))
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *skeleton) SetOnlineStatus(ctx context.Context, id uuid.UUID, status instrumentenum.ConnectionStatus) error {
	err := s.instrumentService.UpdateInstrumentStatus(ctx, id, status)
	if err != nil {
		return err
	}

	return s.cerberusClient.SetInstrumentOnlineStatus(id, status)
}

const messageBatchSize = 1000

func (s *skeleton) UpdateMessageIn(ctx context.Context, messageIn MessageIn) error {
	return s.messageService.UpdateMessageIn(ctx, messageIn)
}

func (s *skeleton) GetUnprocessedMessageIns(ctx context.Context) ([]MessageIn, error) {
	messageIns := make([]MessageIn, 0)
	counter := 0
	for {
		messages, err := s.messageService.GetUnprocessedMessageIns(ctx, messageBatchSize, counter*messageBatchSize, s.cutoffTime)
		if err != nil {
			return nil, err
		}
		messageIns = append(messageIns, messages...)
		if len(messages) < messageBatchSize {
			break
		}
		counter++
	}

	return messageIns, nil
}

func (s *skeleton) UpdateMessageOut(ctx context.Context, messageOut MessageOut) error {
	return s.messageService.UpdateMessageOut(ctx, messageOut)
}

func (s *skeleton) GetUnprocessedMessageOuts(ctx context.Context) ([]MessageOut, error) {
	messageOuts := make([]MessageOut, 0)
	counter := 0
	for {
		messages, err := s.messageService.GetUnprocessedMessageOuts(ctx, messageBatchSize, counter*messageBatchSize, s.cutoffTime)
		if err != nil {
			return nil, err
		}
		messageOuts = append(messageOuts, messages...)
		if len(messages) < messageBatchSize {
			break
		}
		counter++
	}

	return messageOuts, nil
}

func (s *skeleton) GetUnprocessedMessageInsByInstrumentID(ctx context.Context, instrumentID uuid.UUID) ([]MessageIn, error) {
	counter := 0
	unprocessedMessages := make([]MessageIn, 0)
	for {
		messages, err := s.messageService.GetUnprocessedMessageInsByInstrumentID(ctx, instrumentID, messageBatchSize, messageBatchSize*counter)
		if err != nil {
			return nil, err
		}
		unprocessedMessages = append(unprocessedMessages, messages...)
		if len(messages) < messageBatchSize {
			break
		}
		counter++
	}

	return unprocessedMessages, nil
}

func (s *skeleton) GetUnprocessedMessageOutsByInstrumentID(ctx context.Context, instrumentID uuid.UUID) ([]MessageOut, error) {
	counter := 0
	unprocessedMessages := make([]MessageOut, 0)
	for {
		messages, err := s.messageService.GetUnprocessedMessageOutsByInstrumentID(ctx, instrumentID, messageBatchSize, messageBatchSize*counter)
		if err != nil {
			return nil, err
		}
		unprocessedMessages = append(unprocessedMessages, messages...)
		if len(messages) < messageBatchSize {
			break
		}
		counter++
	}

	return unprocessedMessages, nil
}

func (s *skeleton) GetTestCodesToRevokeBySampleCodes(ctx context.Context, instrumentID uuid.UUID, analysisRequestIDs []uuid.UUID) (map[string][]string, error) {
	return s.messageService.GetTestCodesToRevokeBySampleCodes(ctx, instrumentID, analysisRequestIDs)
}

func (s *skeleton) GetTestCodesToCancelBySampleCodes(ctx context.Context, instrumentID uuid.UUID, analysisRequestIDs []uuid.UUID) (map[string][]string, error) {
	return s.messageService.GetTestCodesToCancelBySampleCodes(ctx, instrumentID, analysisRequestIDs)
}

func (s *skeleton) GetMessageOutOrdersBySampleCodesAndRequestMappingIDs(ctx context.Context, sampleCodes []string, instrumentID uuid.UUID, includePending bool) (map[string]map[uuid.UUID][]MessageOutOrder, error) {
	return s.messageService.GetMessageOutOrdersBySampleCodesAndRequestMappingIDs(ctx, sampleCodes, instrumentID, includePending)
}

func (s *skeleton) AddAnalysisRequestsToMessageOutOrder(ctx context.Context, messageOutOrderID uuid.UUID, analysisRequestIDs []uuid.UUID) error {
	return s.messageService.AddAnalysisRequestsToMessageOutOrder(ctx, messageOutOrderID, analysisRequestIDs)
}

func (s *skeleton) SaveMessageIn(ctx context.Context, messageIn MessageIn) (uuid.UUID, error) {
	return s.messageService.SaveMessageIn(ctx, messageIn)
}

func (s *skeleton) RegisterSampleCodesToMessageIn(ctx context.Context, messageID uuid.UUID, sampleCodes []string) error {
	return s.messageService.RegisterSampleCodesToMessageIn(ctx, messageID, sampleCodes)
}
func (s *skeleton) RegisterSampleCodesToMessageOut(ctx context.Context, messageID uuid.UUID, sampleCodes []string) error {
	return s.messageService.RegisterSampleCodesToMessageOut(ctx, messageID, sampleCodes)
}

func (s *skeleton) SaveMessageOut(ctx context.Context, messageOut MessageOut) (uuid.UUID, error) {
	return s.messageService.SaveMessageOut(ctx, messageOut)
}

func (s *skeleton) SaveMessageOutBatch(ctx context.Context, messageOuts []MessageOut) ([]uuid.UUID, error) {
	return s.messageService.SaveMessageOutBatch(ctx, messageOuts)
}

func (s *skeleton) DeleteRevokedUnsentOrderMessagesByAnalysisRequestIDs(ctx context.Context, analysisRequestIDs []uuid.UUID) ([]uuid.UUID, error) {
	return s.messageService.DeleteRevokedUnsentOrderMessagesByAnalysisRequestIDs(ctx, analysisRequestIDs)
}

func (s *skeleton) CreateSampleSeenMessages(messages ...SampleSeenMessage) {
	for i := range messages {
		if messages[i].SeenAt.IsZero() {
			log.Warn().Interface("instrument", messages[i].InstrumentID).Str("module", messages[i].ModuleName).Msg("zero time provided in sample seen message, check if machine data is malformed")
		}
		if messages[i].SampleCode == "" {
			log.Warn().Interface("instrument", messages[i].InstrumentID).Str("module", messages[i].ModuleName).Msg("empty sample code provided in sample seen message, check if machine data is malformed")
		}
	}
	s.messageService.CreateSampleSeenMessages(messages...)
}

func (s *skeleton) migrateUp(ctx context.Context, db *sqlx.DB, schemaName string) error {
	return s.migrator.Run(ctx, db, schemaName)
}

func (s *skeleton) Start() error {
	s.cutoffTime = time.Now().UTC()

	ctx := context.Background()

	_, err := s.postgres.Connect(ctx)
	if err != nil {
		log.Error().Err(err).Msg("failed to connect to database")
		return err
	}
	sqlConn, err := s.postgres.GetSqlConnection()
	if err != nil {
		log.Error().Err(err).Msg("failed to get database connection")
		return err
	}
	s.dbConn.SetSqlConnection(sqlConn)

	go func() {
		<-s.ctx.Done()
		err = s.postgres.Close()
		if err != nil {
			log.Error().Err(err).Msg("failed to close database connection")
		}
	}()

	s.unprocessedHandlingWaitGroup.Add(waitGroupSize)

	err = s.migrateUp(s.ctx, sqlConn, s.dbSchema)
	if err != nil {
		log.Error().Err(err).Msg("migrate up failed")
		return err
	}
	err = s.deleteRemovedProtocolAbilities()
	if err != nil {
		log.Error().Err(err).Msg("delete removed protocol abilities failed")
		return err
	}
	for i := range s.protocols {
		description := ""
		if s.protocols[i].Description != nil {
			description = *s.protocols[i].Description
		}
		err = s.instrumentService.UpsertSupportedProtocol(s.ctx, s.protocols[i].ID, s.protocols[i].Name, description, s.protocols[i].ProtocolAbilities, s.protocols[i].ProtocolSettings)
		if err != nil {
			log.Error().Err(err).Msg("register protocols failed")
			return err
		}
	}

	// Note: Cache instruments on startup
	_, _ = s.instrumentService.GetInstruments(ctx)

	err = s.registerDriverToCerberus(s.ctx)
	if err != nil {
		log.Error().Err(err).Msg("starting skeleton failed due to failed registration of instrument driver to cerberus")
		return err
	}
	go func() {
		s.runCleanupJobs()
		for {
			select {
			case <-time.After(time.Hour * time.Duration(s.config.CleanupJobRunIntervalHours)):
				s.runCleanupJobs()
			case <-s.ctx.Done():
				return
			}
		}
	}()
	for i := 0; i < s.config.AnalysisRequestWorkerPoolSize; i++ {
		go s.processAnalysisRequests(s.ctx)
	}
	go s.consoleLogService.StartConsoleLogSending(s.ctx)
	go s.messageService.StartDEAArchiving(s.ctx, s.config.MessageMaxRetries)
	go s.messageService.StartSampleSeenRegisteringToCerberus(s.ctx)
	go s.messageService.StartSampleCodeRegisteringToDEA(s.ctx)
	s.enqueueUnsyncedMessages(s.ctx)
	go s.processResults(s.ctx)
	go s.processAnalysisResultBatches(s.ctx)
	go s.processControlResultBatches(s.ctx)
	go s.processControlResultIDsFromControlResult(s.ctx)
	go s.submitResultsToCerberus(s.ctx)
	go s.processStuckImagesToDEA(s.ctx)
	go s.processStuckImagesToCerberus(s.ctx)
	go s.validateControlResultsByAnalyteMappings(s.ctx)
	go s.validateControlResultsByAnalyteMappingBatches(s.ctx)
	go s.analysisResultStatusRecalculationAndSendForProcessing(s.ctx)
	go s.analysisResultStatusRecalculationAndSendForProcessingBatches(s.ctx)

	go s.enqueueUnprocessedAnalysisRequests(s.ctx)
	go s.enqueueUnprocessedAnalysisResults(s.ctx)
	go s.enqueueUnprocessedControlResults(s.ctx)
	go s.startInstrumentConfigsFetchJob(s.ctx)
	go s.startExpectedControlResultsFetchJob(s.ctx)
	go s.startReprocessEventsFetchJob(s.ctx)
	go s.startAnalysisRequestFetchJob(s.ctx)
	go s.startAnalysisRequestRevocationReexamineJob(s.ctx)
	go s.processUnvalidatedControlResults(s.ctx)
	go s.validateAnalysisResultStatusAndSend(s.ctx)

	s.unprocessedHandlingWaitGroup.Wait()

	return nil
}

func (s *skeleton) deleteRemovedProtocolAbilities() error {
	existingProtocols, err := s.instrumentService.GetSupportedProtocols(s.ctx)
	if err != nil {
		return err
	}
	for _, protocol := range existingProtocols {
		protocolIdx := -1
		for i := range s.protocols {
			if s.protocols[i].ID == protocol.ID {
				protocolIdx = i
				break
			}
		}
		if protocolIdx == -1 {
			continue
		}
		found := false
		deletedProtocolAbilities := make([]ProtocolAbility, 0)
		for i := range protocol.ProtocolAbilities {
			for _, ability := range s.protocols[protocolIdx].ProtocolAbilities {
				if protocol.ProtocolAbilities[i].ConnectionMode == ability.ConnectionMode {
					found = true
					break
				}
			}
			if !found {
				deletedProtocolAbilities = append(deletedProtocolAbilities, protocol.ProtocolAbilities[i])
			}
		}
		if len(deletedProtocolAbilities) == 0 {
			continue
		}
		err = s.instrumentService.DeleteProtocolAbilities(s.ctx, protocol.ID, deletedProtocolAbilities)
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *skeleton) registerDriverToCerberus(ctx context.Context) error {
	retryCount := 0
	for {
		protocols, err := s.instrumentService.GetSupportedProtocols(ctx)
		if err != nil {
			log.Error().Err(err).Msg("failed to get supported protocols")
			return err
		}
		protocolsTos := convertSupportedProtocolsToSupportedProtocolTOs(protocols)

		manufacturerTests, err := s.instrumentService.GetManufacturerTests(ctx)
		if err != nil {
			log.Error().Err(err).Msg("failed to get manufacturer tests")
			return err
		}
		manufacturerTestTOs := convertSupportedManufacturerTestsToSupportedManufacturerTestTOs(manufacturerTests)

		err = s.cerberusClient.RegisterInstrumentDriver(s.serviceName, s.displayName, s.extraValueKeys, protocolsTos, manufacturerTestTOs, s.encodings, s.reagentManufacturers)
		if err != nil {
			log.Warn().Err(err).Int("retryCount", retryCount).Msg("register instrument driver to cerberus failed")
			retryCount++
			if retryCount >= s.config.InstrumentDriverRegistrationMaxRetry {
				break
			}
			time.Sleep(time.Duration(s.config.InstrumentDriverRegistrationTimeoutSeconds) * time.Second)
			continue
		}
		return nil
	}
	return errors.New("register instrument driver to cerberus failed too many times")
}

func (s *skeleton) enqueueUnprocessedAnalysisRequests(ctx context.Context) {
	for {
		requests, err := s.analysisRepository.GetUnprocessedAnalysisRequests(ctx)
		if err != nil {
			time.Sleep(time.Duration(s.config.GetUnprocessedAnalysisRequestRetryMinutes) * time.Minute)
			continue
		}

		s.unprocessedHandlingWaitGroup.Done()

		for {
			failed := make([]AnalysisRequest, 0)

			err = utils.Partition(len(requests), 500, func(low int, high int) error {
				partition := requests[low:high]

				requestIDs := make([]uuid.UUID, 0)

				for _, request := range partition {
					requestIDs = append(requestIDs, request.ID)
				}

				subjects, err := s.analysisRepository.GetSubjectsByAnalysisRequestIDs(ctx, requestIDs)
				if err != nil {
					failed = append(failed, partition...)
					return err
				}

				for i := range partition {
					if subject, ok := subjects[partition[i].ID]; ok {
						partition[i].SubjectInfo = &subject
					}
				}

				s.manager.GetProcessableAnalysisRequestQueue().Enqueue(partition)

				return nil
			})

			if err != nil {
				requests = failed
				time.Sleep(time.Duration(s.config.UnprocessedAnalysisRequestErrorRetryMinutes) * time.Minute)
				continue
			}

			break
		}

		break
	}
}

func (s *skeleton) enqueueUnprocessedAnalysisResults(ctx context.Context) {
	for {
		resultIDs, err := s.analysisRepository.GetUnprocessedAnalysisResultIDs(ctx)
		if err != nil {
			time.Sleep(time.Duration(s.config.GetUnprocessedAnalysisResultIDsRetryMinutes) * time.Minute)
			continue
		}

		s.unprocessedHandlingWaitGroup.Done()

		for {
			failed := make([]uuid.UUID, 0)

			err = utils.Partition(len(resultIDs), 500, func(low int, high int) error {
				partition := resultIDs[low:high]

				results, err := s.analysisRepository.GetAnalysisResultsByIDs(ctx, partition)
				if err != nil {
					failed = append(failed, partition...)
					return err
				}
				results = s.analysisService.ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents(AnalysisResultSet{Results: results})

				for i := range results {
					analysisRequests, err := s.analysisRepository.GetAnalysisRequestsBySampleCodeAndAnalyteID(ctx, results[i].SampleCode, results[i].AnalyteMapping.AnalyteID)
					if err != nil {
						failed = append(failed, partition...)
						return err
					}

					for j := range analysisRequests {
						results[i].AnalysisRequest = analysisRequests[j]
						s.manager.SendResultForProcessing(results[i])
					}
				}

				return nil
			})
			if err != nil {
				log.Error().Err(err).Msg("GetAnalysisResultsByIDs failed")
				resultIDs = failed
				time.Sleep(time.Duration(s.config.UnprocessedAnalysisResultErrorRetryMinutes) * time.Minute)
				continue
			}

			break
		}

		break
	}
}

func (s *skeleton) enqueueUnprocessedControlResults(ctx context.Context) {
	for {
		controlIDs, err := s.analysisRepository.GetUnprocessedControlResultIDs(ctx)
		if err != nil {
			time.Sleep(time.Duration(s.config.GetUnprocessedControlResultIDsRetryMinutes) * time.Minute)
			continue
		}

		s.unprocessedHandlingWaitGroup.Done()

		for {
			failed := make([]uuid.UUID, 0)

			err = utils.Partition(len(controlIDs), 500, func(low int, high int) error {
				partition := controlIDs[low:high]
				standaloneControlResults := make([]StandaloneControlResult, 0)
				reagentIDSlice := make([]uuid.UUID, 0)
				reagentIDMap := make(map[uuid.UUID]interface{})
				var controlMap map[uuid.UUID]ControlResult
				var reagentMap map[uuid.UUID]Reagent
				var controlReagentMap map[uuid.UUID][]uuid.UUID

				controlReagentMap, err = s.analysisRepository.GetControlReagentRelationsByControlResultIDs(ctx, partition)
				if err != nil {
					failed = append(failed, partition...)
					return err
				}
				controlMap, err = s.analysisRepository.GetControlResultsByIDs(ctx, partition)
				if err != nil {
					failed = append(failed, partition...)
					return err
				}
				for controlResultID := range controlMap {
					controlResult := controlMap[controlResultID]
					controlResult, err = s.analysisService.SetControlResultIsValidAndExpectedControlResultId(controlResult)
					if err != nil {
						failed = append(failed, partition...)
						return err
					}
					controlMap[controlResultID] = controlResult
				}

				for _, reagentIDs := range controlReagentMap {
					for i := range reagentIDs {
						if _, ok := reagentIDMap[reagentIDs[i]]; !ok {
							reagentIDMap[reagentIDs[i]] = nil
						}
					}
				}
				for key := range reagentIDMap {
					reagentIDSlice = append(reagentIDSlice, key)
				}

				reagentMap, err = s.analysisRepository.GetReagentsByIDs(ctx, reagentIDSlice)
				if err != nil {
					failed = append(failed, partition...)
					return err
				}
				for controlID, reagentIDs := range controlReagentMap {
					if _, ok := controlMap[controlID]; ok {
						reagents := make([]Reagent, 0)
						standaloneControlResult := StandaloneControlResult{ControlResult: controlMap[controlID]}
						for i := range reagentIDs {
							if _, ok := reagentMap[reagentIDs[i]]; ok {
								reagents = append(reagents, reagentMap[reagentIDs[i]])
							}
						}
						standaloneControlResult.Reagents = reagents
						standaloneControlResults = append(standaloneControlResults, standaloneControlResult)
					}
				}

				for i := range standaloneControlResults {
					s.manager.SendControlResultForProcessing(standaloneControlResults[i])
				}

				return nil
			})

			if err != nil {
				log.Error().Err(err).Msg("Get or Validate ControlResults failed")
				controlIDs = failed
				time.Sleep(time.Duration(s.config.UnprocessedAnalysisResultErrorRetryMinutes) * time.Minute)
				continue
			}

			break
		}

		break
	}
}

func (s *skeleton) processAnalysisRequests(ctx context.Context) {
	log.Trace().Msg("Starting to process analysis requests")

	for {
		select {
		case <-ctx.Done():
			log.Trace().Msg("Stopping to process analysis requests")
			return
		default:
			requests := s.manager.GetProcessableAnalysisRequestQueue().Dequeue()

			if ctx.Err() != nil {
				log.Trace().Msg("Stopping to process analysis requests")
				return
			}

			err := s.GetCallbackHandler().HandleAnalysisRequests(requests)
			if err != nil {
				log.Error().Err(err).Msg("Handle analysis requests failed")
				if !errors.Is(err, ErrSkipAnalysisRequests) {
					continue
				}
			}
			log.Debug().Msgf("Processing %d analysis requests in batch", len(requests))
			err = s.analysisService.ProcessAnalysisRequests(ctx, requests)
			if err != nil {
				log.Error().Err(err).Msg("Failed to process analysis requests")
			}
		}
	}
}

func (s *skeleton) enqueueUnsyncedMessages(ctx context.Context) {
	go func() {
		counter := 0
		for {
			unsyncedMessages, err := s.messageService.GetUnsyncedMessageIns(ctx, messageBatchSize, messageBatchSize*counter, s.cutoffTime)
			if err != nil {
				log.Error().Err(err).Msg("enqueue unsynced message ins failed")
				time.Sleep(time.Second * 15)
				continue
			}
			s.messageService.EnqueueMessageInsForArchiving(unsyncedMessages...)
			if len(unsyncedMessages) < messageBatchSize {
				return
			}
			counter++
		}
	}()
	go func() {
		counter := 0
		for {
			unsyncedMessages, err := s.messageService.GetUnsyncedMessageOuts(ctx, messageBatchSize, messageBatchSize*counter, s.cutoffTime)
			if err != nil {
				log.Error().Err(err).Msg("enqueue unsynced message outs failed")
				time.Sleep(time.Second * 15)
				continue
			}
			s.messageService.EnqueueMessageOutsForArchiving(unsyncedMessages...)
			if len(unsyncedMessages) < messageBatchSize {
				return
			}
			counter++
		}
	}()
}

func (s *skeleton) processResults(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(s.config.ResultBufferFlushTimeout) * time.Second)
	for {
		select {
		case <-ctx.Done():
			return
		case result, ok := <-s.manager.GetResultChan():
			if !ok {
				log.Fatal().Msg("processing analysis results stopped: results channel closed")
			}
			s.resultsBuffer = append(s.resultsBuffer, result)
			if len(s.resultsBuffer) >= s.config.ResultTransferBatchSize {
				s.resultBatchesChan <- s.resultsBuffer
				s.resultsBuffer = make([]AnalysisResult, 0, s.config.ResultTransferBatchSize)
			}
		case controlResult, ok := <-s.manager.GetControlResultChan():
			if !ok {
				log.Fatal().Msg("processing control results stopped: control results channel closed")
			}
			s.controlResultsBuffer = append(s.controlResultsBuffer, controlResult)
			if len(s.controlResultsBuffer) >= s.config.ResultTransferBatchSize {
				s.controlResultBatchesChan <- s.controlResultsBuffer
				s.controlResultsBuffer = make([]StandaloneControlResult, 0, s.config.ResultTransferBatchSize)
			}
		case <-ticker.C:
			if len(s.resultsBuffer) > 0 {
				s.resultBatchesChan <- s.resultsBuffer
				s.resultsBuffer = make([]AnalysisResult, 0, s.config.ResultTransferBatchSize)
			}
			if len(s.controlResultsBuffer) > 0 {
				s.controlResultBatchesChan <- s.controlResultsBuffer
				s.controlResultsBuffer = make([]StandaloneControlResult, 0, s.config.ResultTransferBatchSize)
			}
		}
	}
}

func (s *skeleton) processAnalysisResultBatches(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case resultsBatch, ok := <-s.resultBatchesChan:
			if !ok {
				log.Fatal().Msg("processing analysis result batches stopped: resultBatches channel closed")
			}

			if len(resultsBatch) < 1 {
				continue
			}
			results := make([]AnalysisResult, 0)
			resultsNotYetSyncedToDEA := make([]AnalysisResult, 0)
			resultsToRetry := make([]AnalysisResult, 0)
			messageInIDs := make([]uuid.UUID, 0)
			for i := range resultsBatch {
				retryResult := false
				controls, controlsToRetry := s.updateControlResultsWithDEARawMessageID(ctx, resultsBatch[i].ControlResults)
				if len(controlsToRetry) != 0 || len(controls) != len(resultsBatch[i].ControlResults) {
					resultsToRetry = append(resultsToRetry, resultsBatch[i])
					continue
				}
				resultsBatch[i].ControlResults = controls
				for j := range resultsBatch[i].Reagents {
					reagentControls, reagentControlsToRetry := s.updateControlResultsWithDEARawMessageID(ctx, resultsBatch[i].Reagents[j].ControlResults)
					if len(reagentControlsToRetry) != 0 || len(reagentControls) != len(resultsBatch[i].Reagents[j].ControlResults) {
						retryResult = true
						break
					}
					resultsBatch[i].Reagents[j].ControlResults = reagentControls
				}
				if retryResult {
					resultsToRetry = append(resultsToRetry, resultsBatch[i])
					continue
				}
				if resultsBatch[i].deaRawMessageID.Valid {
					results = append(results, resultsBatch[i])
					continue
				}
				messageInIDs = append(messageInIDs, resultsBatch[i].MessageInID)
				resultsNotYetSyncedToDEA = append(resultsNotYetSyncedToDEA, resultsBatch[i])
			}
			messages, err := s.messageService.GetMessageInsByIDs(ctx, messageInIDs)
			if err != nil {
				time.AfterFunc(time.Duration(s.config.ResultTransferFlushTimeout)*time.Second, func() {
					s.resultBatchesChan <- resultsBatch
				})
				continue
			}
			messagesByIDs := make(map[uuid.UUID]MessageIn)
			for i := range messages {
				messagesByIDs[messages[i].ID] = messages[i]
			}
			for _, result := range resultsNotYetSyncedToDEA {
				message, ok := messagesByIDs[result.MessageInID]
				if !ok {
					log.Error().Interface("messageInID", result.MessageInID).Msg("message ID of analysis result not found in database")
					continue
				}
				if !message.deaRawMessageID.Valid {
					resultsToRetry = append(resultsToRetry, result)
					continue
				}

				result.deaRawMessageID = message.deaRawMessageID
				err = s.analysisRepository.UpdateAnalysisResultDEARawMessageID(ctx, result.ID, result.deaRawMessageID)
				if err != nil {
					resultsToRetry = append(resultsToRetry, result)
					continue
				}
				results = append(results, result)
			}
			if len(results) > 0 {
				err = s.analysisService.QueueAnalysisResults(ctx, results)
				if err != nil {
					resultsToRetry = append(resultsToRetry, results...)
				}
			}
			if len(resultsToRetry) == 0 {
				continue
			}
			time.AfterFunc(time.Duration(s.config.ResultTransferFlushTimeout)*time.Second, func() {
				s.resultBatchesChan <- resultsToRetry
			})
		}
	}
}

func (s *skeleton) updateControlResultsWithDEARawMessageID(ctx context.Context, controlResultBatch []ControlResult) ([]ControlResult, []uuid.UUID) {
	notYetSyncedToDEAIndex := make([]int, 0)
	messageInIDs := make([]uuid.UUID, 0)
	controlIDsToRetry := make([]uuid.UUID, 0)
	if controlResultBatch == nil || len(controlResultBatch) == 0 {
		return controlResultBatch, controlIDsToRetry
	}
	for i := range controlResultBatch {
		if controlResultBatch[i].deaRawMessageID.Valid {
			continue
		}
		messageInIDs = append(messageInIDs, controlResultBatch[i].MessageInID)
		notYetSyncedToDEAIndex = append(notYetSyncedToDEAIndex, i)
	}
	messages, err := s.messageService.GetMessageInsByIDs(ctx, messageInIDs)
	if err != nil {
		for i := range controlResultBatch {
			controlIDsToRetry = append(controlIDsToRetry, controlResultBatch[i].ID)
		}
		return controlResultBatch, controlIDsToRetry
	}
	messagesByIDs := make(map[uuid.UUID]MessageIn)
	for i := range messages {
		messagesByIDs[messages[i].ID] = messages[i]
	}
	for _, index := range notYetSyncedToDEAIndex {
		message, ok := messagesByIDs[controlResultBatch[index].MessageInID]
		if !ok {
			controlIDsToRetry = append(controlIDsToRetry, controlResultBatch[index].ID)
			log.Error().Interface("messageInID", controlResultBatch[index].MessageInID).Msg("message ID of control result not found in database")
			continue
		}
		if !message.deaRawMessageID.Valid {
			controlIDsToRetry = append(controlIDsToRetry, controlResultBatch[index].ID)
			continue
		}

		controlResultBatch[index].deaRawMessageID = message.deaRawMessageID
		err = s.analysisRepository.UpdateControlResultDEARawMessageID(ctx, controlResultBatch[index].ID, controlResultBatch[index].deaRawMessageID)
		if err != nil {
			controlIDsToRetry = append(controlIDsToRetry, controlResultBatch[index].ID)
			continue
		}
	}
	return controlResultBatch, controlIDsToRetry
}

func (s *skeleton) processControlResultBatches(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case standaloneControlResultBatch, ok := <-s.controlResultBatchesChan:
			if !ok {
				log.Fatal().Msg("processing control result batches stopped: controlResultBatchesChan channel closed")
			}

			if len(standaloneControlResultBatch) < 1 {
				continue
			}
			controlResults := make([]ControlResult, 0)
			standaloneControlResultMap := make(map[uuid.UUID]StandaloneControlResult)
			controlResultsToRetry := make([]StandaloneControlResult, 0)
			controlResultsToQueue := make([]StandaloneControlResult, 0)
			for i := range standaloneControlResultBatch {
				controlResults = append(controlResults, standaloneControlResultBatch[i].ControlResult)
				standaloneControlResultMap[standaloneControlResultBatch[i].ControlResult.ID] = standaloneControlResultBatch[i]
			}
			controlResults, _ = s.updateControlResultsWithDEARawMessageID(ctx, controlResults)
			for i := range controlResults {
				if _, found := standaloneControlResultMap[controlResults[i].ID]; found {
					standaloneControlResult := standaloneControlResultMap[controlResults[i].ID]
					standaloneControlResult.ControlResult = controlResults[i]
					standaloneControlResultMap[controlResults[i].ID] = standaloneControlResult
				}
			}
			for key, standaloneControlResult := range standaloneControlResultMap {
				if standaloneControlResult.deaRawMessageID.Valid {
					controlResultsToQueue = append(controlResultsToQueue, standaloneControlResultMap[key])
				} else {
					controlResultsToRetry = append(controlResultsToRetry, standaloneControlResultMap[key])
				}
			}

			if len(controlResultsToQueue) > 0 {
				err := s.analysisService.QueueControlResults(ctx, controlResultsToQueue)
				if err != nil {
					controlResultsToRetry = append(controlResultsToRetry, controlResultsToQueue...)
				} else {
					resultIDs := make([]uuid.UUID, 0)
					for i := range controlResultsToQueue {
						resultIDs = append(resultIDs, controlResultsToQueue[i].ResultIDs...)
					}
					s.analysisResultIDsFromControlResult <- resultIDs
				}
			}
			if len(controlResultsToRetry) == 0 {
				continue
			}
			time.AfterFunc(time.Duration(s.config.ResultTransferFlushTimeout)*time.Second, func() {
				s.controlResultBatchesChan <- controlResultsToRetry
			})
		}
	}
}

func (s *skeleton) processControlResultIDsFromControlResult(ctx context.Context) {
	for {
		select {
		case analysisResultIDs, ok := <-s.analysisResultIDsFromControlResult:
			if !ok {
				log.Fatal().Msg("processing analysis result IDs stopped: analysisResultIDsFromControlResult channel closed")
			}

			if len(analysisResultIDs) < 1 {
				continue
			}

			analysisResults, err := s.analysisService.GetAnalysisResultsByIDsWithRecalculatedStatus(ctx, analysisResultIDs, true)
			if err != nil {
				log.Error().Err(err).Msg("get analysis results by analysisResultIds with recalculated status failed")
				time.AfterFunc(time.Duration(s.config.ResultTransferFlushTimeout)*time.Second, func() {
					s.analysisResultIDsFromControlResult <- analysisResultIDs
				})
				continue
			}
			analysisResults = s.analysisService.ProcessAnalysisResultSetAndSeparateKnownControlResultsAndReagents(AnalysisResultSet{Results: analysisResults})

			retryIDs := make([]uuid.UUID, 0)
			for i := range analysisResults {
				analyteRequests, err := s.analysisRepository.GetAnalysisRequestsBySampleCodeAndAnalyteID(ctx, analysisResults[i].SampleCode, analysisResults[i].AnalyteMapping.AnalyteID)
				if err != nil {
					log.Error().Err(err).Msg("get analysis requests by sample code and analyteID failed")
					retryIDs = append(retryIDs, analysisResults[i].ID)
					continue
				}

				for j := range analyteRequests {
					analysisResults[i].AnalysisRequest = analyteRequests[j]
					s.manager.SendResultForProcessing(analysisResults[i])
				}
			}
			if len(retryIDs) > 0 {
				time.AfterFunc(time.Duration(s.config.ResultTransferFlushTimeout)*time.Second, func() {
					s.analysisResultIDsFromControlResult <- retryIDs
				})
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *skeleton) analysisResultStatusRecalculationAndSendForProcessing(ctx context.Context) {
	s.unprocessedHandlingWaitGroup.Wait()
	for {
		select {
		case <-ctx.Done():
			return
		case result, ok := <-s.manager.GetAnalysisResultStatusRecalculationChan():
			if !ok {
				log.Fatal().Msg("recalculating analysis result statuses stopped: results channel closed")
			}
			s.analysisResultStatusControlIdsBuffer = append(s.analysisResultStatusControlIdsBuffer, result...)
			if len(s.analysisResultStatusControlIdsBuffer) >= 500 {
				s.analysisResultStatusControlIdBatchesChan <- s.analysisResultStatusControlIdsBuffer
				s.analysisResultStatusControlIdsBuffer = make([]uuid.UUID, 0, 500)
			}
		case <-time.After(3 * time.Second):
			if len(s.analysisResultStatusControlIdsBuffer) > 0 {
				s.analysisResultStatusControlIdBatchesChan <- s.analysisResultStatusControlIdsBuffer
				s.analysisResultStatusControlIdsBuffer = make([]uuid.UUID, 0, 500)
			}
		}
	}
}

func (s *skeleton) analysisResultStatusRecalculationAndSendForProcessingBatches(ctx context.Context) {
	for {
		select {
		case controlResultIDsBatch, ok := <-s.analysisResultStatusControlIdBatchesChan:
			if !ok {
				log.Fatal().Msg("recalculating analysis result status batches stopped: resultBatches channel closed")
			}

			if len(controlResultIDsBatch) < 1 {
				continue
			}

			controlResults, err := s.analysisRepository.GetControlResultsByIDs(ctx, controlResultIDsBatch)
			if err != nil {
				time.AfterFunc(30*time.Second, func() {
					s.analysisResultStatusControlIdBatchesChan <- controlResultIDsBatch
				})
				continue
			}
			standaloneControlResults := make([]StandaloneControlResult, 0)
			for controlResultID := range controlResults {
				standaloneControlResults = append(standaloneControlResults, StandaloneControlResult{
					ControlResult: controlResults[controlResultID],
					Reagents:      nil,
					ResultIDs:     nil,
				})
			}

			go func(controlResults []StandaloneControlResult) {
				for i := range controlResults {
					s.manager.SendControlResultForProcessing(controlResults[i])
				}
			}(standaloneControlResults)

			err = s.analysisService.AnalysisResultStatusRecalculationAndSendForProcessingIfFinal(ctx, controlResultIDsBatch)
			if err != nil {
				time.AfterFunc(30*time.Second, func() {
					s.analysisResultStatusControlIdBatchesChan <- controlResultIDsBatch
				})
				continue
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *skeleton) validateControlResultsByAnalyteMappings(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case result, ok := <-s.manager.GetControlValidationChan():
			if !ok {
				log.Fatal().Msg("validating control results stopped: results channel closed")
			}
			s.controlValidationAnalyteMappingsBuffer = append(s.controlValidationAnalyteMappingsBuffer, result...)
			if len(s.controlValidationAnalyteMappingsBuffer) >= 500 {
				s.controlValidationAnalyteMappingBatchesChan <- s.controlValidationAnalyteMappingsBuffer
				s.controlValidationAnalyteMappingsBuffer = make([]uuid.UUID, 0, 500)
			}
		case <-time.After(3 * time.Second):
			if len(s.controlValidationAnalyteMappingsBuffer) > 0 {
				s.controlValidationAnalyteMappingBatchesChan <- s.controlValidationAnalyteMappingsBuffer
				s.controlValidationAnalyteMappingsBuffer = make([]uuid.UUID, 0, 500)
			}
		}
	}
}

func (s *skeleton) validateControlResultsByAnalyteMappingBatches(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case analyteMappingIDsBatch, ok := <-s.controlValidationAnalyteMappingBatchesChan:
			if !ok {
				log.Fatal().Msg("validating control result batches stopped: resultBatches channel closed")
			}

			if len(analyteMappingIDsBatch) < 1 {
				continue
			}

			err := s.analysisService.ValidateAndUpdatingExistingControlResults(ctx, analyteMappingIDsBatch)
			if err != nil {
				time.AfterFunc(30*time.Second, func() {
					s.controlValidationAnalyteMappingBatchesChan <- analyteMappingIDsBatch
				})
				continue
			}
		}
	}
}

func (s *skeleton) processUnvalidatedControlResults(ctx context.Context) {
	for {
		err := s.analysisService.ValidateAndUpdatingExistingControlResults(ctx, []uuid.UUID{})
		if err != nil {
			log.Error().Err(err).Msg("startup process of validating control results failed")
		}
		s.unprocessedHandlingWaitGroup.Done()
		return
	}
}

func (s *skeleton) validateAnalysisResultStatusAndSend(ctx context.Context) {
	for {
		s.unprocessedHandlingWaitGroup.Wait()
		err := s.analysisService.AnalysisResultStatusRecalculationAndSendForProcessingIfFinal(ctx, []uuid.UUID{})
		if err != nil {
			log.Error().Err(err).Msg("startup process of recalculating analysis result statuses and send FINAL ones for processing")
		}
		return
	}
}

const limit = 5000

func (s *skeleton) runCleanupJobs() {
	s.cleanupCerberusQueueItems()
	s.cleanupAnalysisResults()
	s.cleanupAnalysisRequests()
	s.cleanupMessageOut()
	s.cleanupMessageIn()
}

func (s *skeleton) cleanupCerberusQueueItems() {
	for {
		select {
		case <-s.ctx.Done():
			log.Trace().Msg("stopping to cleanup cerberus queue items")
			return
		default:
			deletedRows, err := s.analysisRepository.DeleteOldCerberusQueueItems(s.ctx, s.config.CleanupDays, limit)
			if err != nil {
				log.Error().Err(err).Msg("cleanup old cerberus queue items failed")
				return
			}
			if int(deletedRows) < limit {
				return
			}
		}
	}
}

func (s *skeleton) cleanupAnalysisRequests() {
	for {
		select {
		case <-s.ctx.Done():
			log.Trace().Msg("stopping to cleanup analysis requests")
			return
		default:
			tx, err := s.analysisRepository.CreateTransaction(s.ctx)
			if err != nil {
				log.Error().Err(err).Msg("cleanup old analysis requests failed")
				return
			}
			deletedRows, err := s.analysisRepository.DeleteOldAnalysisRequestsWithTx(s.ctx, s.config.CleanupDays, limit, tx)
			if err != nil {
				_ = tx.Rollback()
				log.Error().Err(err).Msg("cleanup old analysis requests failed")
				return
			}
			err = tx.Commit()
			if err != nil {
				_ = tx.Rollback()
				log.Error().Err(err).Msg("cleanup old analysis requests failed")
				return
			}
			if int(deletedRows) < limit {
				return
			}
		}
	}
}

func (s *skeleton) cleanupAnalysisResults() {
	for {
		select {
		case <-s.ctx.Done():
			log.Trace().Msg("stopping to cleanup analysis results")
			return
		default:
			tx, err := s.analysisRepository.CreateTransaction(s.ctx)
			if err != nil {
				log.Error().Err(err).Msg("cleanup old analysis results failed")
				return
			}
			deletedRows, err := s.analysisRepository.DeleteOldAnalysisResultsWithTx(s.ctx, s.config.CleanupDays, limit, tx)
			if err != nil {
				_ = tx.Rollback()
				log.Error().Err(err).Msg("cleanup old analysis results failed")
				return
			}
			err = tx.Commit()
			if err != nil {
				_ = tx.Rollback()
				log.Error().Err(err).Msg("cleanup old analysis results failed")
				return
			}
			if int(deletedRows) < limit {
				return
			}
		}
	}
}

func (s *skeleton) cleanupMessageIn() {
	for {
		select {
		case <-s.ctx.Done():
			log.Trace().Msg("stopping to cleanup message in")
			return
		default:
			deletedRows, err := s.messageService.DeleteOldMessageInRecords(s.ctx, s.config.CleanupDays, limit)
			if err != nil {
				log.Error().Err(err).Msg("cleanup old message in records failed")
				return
			}
			if int(deletedRows) < limit {
				return
			}
		}
	}
}

func (s *skeleton) cleanupMessageOut() {
	for {
		select {
		case <-s.ctx.Done():
			log.Trace().Msg("stopping to cleanup message out")
			return
		default:
			deletedRows, err := s.messageService.DeleteOldMessageOutRecords(s.ctx, s.config.CleanupDays, limit)
			if err != nil {
				log.Error().Err(err).Msg("cleanup old message out records failed")
				return
			}
			if int(deletedRows) < limit {
				return
			}
		}
	}
}

func (s *skeleton) submitResultsToCerberus(ctx context.Context) {
	tickerTriggerDuration := time.Duration(s.config.ResultTransferFlushTimeout) * time.Second
	ticker := time.NewTicker(tickerTriggerDuration)
	continuousTrigger := make(chan []CerberusQueueItem)
	for {
		select {
		case <-ctx.Done():
			log.Debug().Msg("Stopping analysis result submit job")
			ticker.Stop()
			return
		case queueItems := <-continuousTrigger:
			if len(queueItems) == 0 {
				continue
			}
			executionStarted := time.Now()
			log.Trace().Msgf("Triggered result sending to cerberus. Sending %d batches", len(queueItems))
			ticker.Stop()

			sentResultCount := 0
			for _, queueItem := range queueItems {
				switch queueItem.DataType {
				case AnalysisResultDataType:
					var analysisResult []AnalysisResultTO
					if err := json.Unmarshal([]byte(queueItem.JsonMessage), &analysisResult); err != nil {
						log.Error().Err(err).Msg("Failed to unmarshal analysis results")
						continue
					}

					response, err := s.cerberusClient.SendAnalysisResultBatch(analysisResult)
					if err != nil {
						log.Error().Err(err).Msg("Failed to send analysis result to cerberus")
					}

					if !response.HasResult() {
						continue
					}

					sentResultCount += len(analysisResult)

					responseJsonMessage, _ := json.Marshal(response.AnalysisResultBatchItemInfoList)

					cerberusQueueItem := CerberusQueueItem{
						ID:                  queueItem.ID,
						LastHTTPStatus:      response.HTTPStatusCode,
						LastError:           response.ErrorMessage,
						RawResponse:         response.RawResponse,
						ResponseJsonMessage: string(responseJsonMessage),
					}
					if !response.IsSuccess() {
						utcNow := time.Now().UTC()
						cerberusQueueItem.LastErrorAt = &utcNow
						cerberusQueueItem.RetryNotBefore = utcNow.Add(time.Duration(s.config.CerberusQueueItemRetryTimeout) * time.Minute)
					}

					err = s.analysisRepository.UpdateCerberusQueueItemStatus(ctx, cerberusQueueItem)
					if err != nil {
						log.Error().Err(err).Msg("Failed to update the status of the cerberus queue item")
					}

					s.analysisService.SaveCerberusIDsForAnalysisResultBatchItems(ctx, response.AnalysisResultBatchItemInfoList)
					s.analysisService.SaveCerberusIDsForControlResultBatchItems(ctx, response.ControlResultBatchItemList)
					s.analysisService.SaveCerberusIDsForReagentBatchItems(ctx, response.ReagentBatchItemList)

					log.Trace().Int64("elapsedExecutionTime", time.Since(executionStarted).Milliseconds()).
						Msgf("Sent (or tried to send) %d analysis results to cerberus", sentResultCount)
				case ControlResultDataType:
					var controlResults []StandaloneControlResultTO
					if err := json.Unmarshal([]byte(queueItem.JsonMessage), &controlResults); err != nil {
						log.Error().Err(err).Msg("Failed to unmarshal control results")
						continue
					}

					response, err := s.cerberusClient.SendControlResultBatch(controlResults)
					if err != nil {
						log.Error().Err(err).Msg("Failed to send control result to cerberus")
					}

					if !response.HasResult() {
						continue
					}

					sentResultCount += len(controlResults)

					responseJsonMessage, _ := json.Marshal(response)

					cerberusQueueItem := CerberusQueueItem{
						ID:                  queueItem.ID,
						LastHTTPStatus:      response.HTTPStatusCode,
						LastError:           response.ErrorMessage,
						RawResponse:         response.RawResponse,
						ResponseJsonMessage: string(responseJsonMessage),
					}
					if !response.IsSuccess() {
						utcNow := time.Now().UTC()
						cerberusQueueItem.LastErrorAt = &utcNow
						cerberusQueueItem.RetryNotBefore = utcNow.Add(time.Duration(s.config.CerberusQueueItemRetryTimeout) * time.Minute)
					}

					err = s.analysisRepository.UpdateCerberusQueueItemStatus(ctx, cerberusQueueItem)
					if err != nil {
						log.Error().Err(err).Msg("Failed to update the status of the cerberus queue item")
					}

					s.analysisService.SaveCerberusIDsForControlResultBatchItems(ctx, response.ControlResultBatchItemInfoList)
					s.analysisService.SaveCerberusIDsForReagentBatchItems(ctx, response.ReagentBatchItemInfoList)

					log.Trace().Int64("elapsedExecutionTime", time.Since(executionStarted).Milliseconds()).
						Msgf("Sent (or tried to send) %d control results to cerberus", sentResultCount)
				default:
					log.Error().Interface("queueItem", queueItem).Msg("Unsupported Cerberus QueueItem data type!")
				}
			}

			queueItems, err := s.analysisRepository.GetAnalysisResultQueueItems(ctx)
			if err != nil {
				log.Error().Err(err).Msg("Failed to get cerberus queue items")
			}
			if len(queueItems) < 1 {
				ticker.Reset(tickerTriggerDuration)
				break
			}
			go func() {
				time.Sleep(1 * time.Second)
				continuousTrigger <- queueItems
			}()
		case <-ticker.C:
			queueItems, err := s.analysisRepository.GetAnalysisResultQueueItems(ctx)
			if err != nil {
				log.Error().Err(err).Msg("Failed to get cerberus queue items")
				break
			}
			go func() {
				time.Sleep(50 * time.Millisecond)
				continuousTrigger <- queueItems
			}()
		}
	}
}

func (s *skeleton) processStuckImagesToDEA(ctx context.Context) {
	tickerTriggerDuration := time.Duration(s.config.ImageRetrySeconds) * time.Second
	ticker := time.NewTicker(tickerTriggerDuration)

	for {
		select {
		case <-ctx.Done():
			log.Debug().Msg("Stopping DEA stuck image processing job")
			ticker.Stop()
			return
		case <-ticker.C:
			ticker.Stop()
			log.Trace().Msg("Scheduled DEA stuck image processing")
			s.analysisService.ProcessStuckImagesToDEA(ctx)
			ticker.Reset(tickerTriggerDuration)
		}
	}
}

func (s *skeleton) processStuckImagesToCerberus(ctx context.Context) {
	tickerTriggerDuration := time.Duration(s.config.ImageRetrySeconds) * time.Second
	ticker := time.NewTicker(tickerTriggerDuration)

	for {
		select {
		case <-ctx.Done():
			log.Debug().Msg("Stopping cerberus stuck image processing job")
			ticker.Stop()
			return
		case <-ticker.C:
			ticker.Stop()
			log.Trace().Msg("Scheduled cerberus stuck image processing")
			s.analysisService.ProcessStuckImagesToCerberus(ctx)
			ticker.Reset(tickerTriggerDuration)
		}
	}
}

const (
	syncTypeInstrument             = "instrument"
	syncTypeNewWorkItem            = "newWorkItem"
	syncTypeRevocation             = "revocation"
	syncTypeReexamine              = "reexamine"
	syncTypeReprocess              = "reprocess"
	syncTypeExpectedControlResults = "expectedControlResults"
)

func (s *skeleton) startInstrumentConfigsFetchJob(ctx context.Context) {
	go s.longPollClient.StartInstrumentConfigsLongPolling(ctx)
	for {
		select {
		case instrumentMessage := <-s.longPollClient.GetInstrumentConfigsChan():
			err := s.processInstrumentMessage(ctx, instrumentMessage)
			if err != nil {
				log.Warn().Err(err).Interface("Message", instrumentMessage).Msg("Failed to process instrument message from Cerberus")
				continue
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *skeleton) startExpectedControlResultsFetchJob(ctx context.Context) {
	go s.longPollClient.StartExpectedControlResultsLongPolling(ctx)
	for {
		select {
		case expectedControlResult := <-s.longPollClient.GetExpectedControlResultsChan():
			err := s.processExpectedControlResult(ctx, expectedControlResult)
			if err != nil {
				log.Warn().Err(err).Interface("Message", expectedControlResult).Msg("Failed to process expected control result")
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *skeleton) processInstrumentMessage(ctx context.Context, message InstrumentMessageTO) error {
	switch message.MessageType {
	case MessageTypeCreate:
		log.Info().Msgf("Processing creation event for InstrumentId: %s", message.InstrumentId)
		instrument := convertInstrumentTOToInstrument(*message.Instrument)
		id, err := s.instrumentService.CreateInstrument(ctx, instrument)
		if err != nil {
			return err
		}
		log.Info().Interface("UUID", id).Msg("Created instrument")
	case MessageTypeUpdate:
		log.Info().Msgf("Processing update event for InstrumentId: %s", message.InstrumentId)
		instrument := convertInstrumentTOToInstrument(*message.Instrument)
		err := s.instrumentService.UpdateInstrument(ctx, instrument, *message.UserId)
		if err != nil {
			return err
		}
		log.Info().Msg("Updated instrument")
	case MessageTypeDelete:
		log.Info().Msgf("Processing deletion event for InstrumentId: %s", message.InstrumentId)
		err := s.instrumentService.DeleteInstrument(ctx, message.InstrumentId)
		if err != nil {
			return err
		}
		log.Info().Msg("Deleted instrument")
	default:
		log.Warn().Msgf("Unknown message type for InstrumentId: %s", message.InstrumentId)
	}
	return nil
}

func (s *skeleton) processExpectedControlResult(ctx context.Context, controlResultMessage ExpectedControlResultMessageTO) error {
	switch controlResultMessage.MessageType {
	case MessageTypeCreate:
		log.Info().Msgf("Processing expected control result creation event for InstrumentId: %s", controlResultMessage.InstrumentId)
		expectedControlResult := convertTOsToExpectedControlResults(controlResultMessage.ExpectedControlResults)
		err := s.instrumentService.CreateExpectedControlResults(ctx, expectedControlResult, controlResultMessage.UserId)
		if err != nil {
			return err
		}
	case MessageTypeUpdate:
		log.Info().Msgf("Processing expected control result update event for InstrumentId: %s", controlResultMessage.InstrumentId)
		expectedControlResult := convertTOsToExpectedControlResults(controlResultMessage.ExpectedControlResults)
		err := s.instrumentService.UpdateExpectedControlResults(ctx, *controlResultMessage.InstrumentId, expectedControlResult, controlResultMessage.UserId)
		if err != nil {
			return err
		}
	case MessageTypeDelete:
		log.Info().Msgf("Processing deletion event for ExpectedControlResultId: %s", controlResultMessage.DeletedExpectedControlResultId)
		err := s.instrumentService.DeleteExpectedControlResult(ctx, *controlResultMessage.DeletedExpectedControlResultId, controlResultMessage.UserId)
		if err != nil {
			return err
		}
	default:
		log.Warn().Interface("Message", controlResultMessage).Msg("Unknown message type")
	}
	return nil
}

func (s *skeleton) startReprocessEventsFetchJob(ctx context.Context) {
	go s.longPollClient.StartReprocessEventsLongPolling(ctx)
	for {
		select {
		case reprocessMessage := <-s.longPollClient.GetReprocessEventsChan():
			err := s.processReprocessMessage(ctx, reprocessMessage)
			if err != nil {
				time.AfterFunc(time.Second*time.Duration(s.config.LongPollingRetrySeconds), func() {
					s.longPollClient.GetReprocessEventsChan() <- reprocessMessage
				})
				continue
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *skeleton) processReprocessMessage(ctx context.Context, message ReprocessMessageTO) error {
	switch message.MessageType {
	case MessageTypeRetransmitResult:
		if str, ok := message.ReprocessId.(string); ok {
			resultId, err := uuid.Parse(str)
			if err != nil {
				return fmt.Errorf("invalid UUID format for message type: %s", MessageTypeRetransmitResult)
			}
			err = s.analysisService.RetransmitResult(ctx, resultId)
			if err != nil {
				return err
			}
		} else {
			return fmt.Errorf("unexpected reprocess id type for message type: %s", MessageTypeRetransmitResult)
		}
	case MessageTypeReprocessBySampleCode:
		var sampleCode string
		var ok bool
		if sampleCode, ok = message.ReprocessId.(string); !ok {
			return fmt.Errorf("unexpected reprocess id type for message type: %s", MessageTypeReprocessBySampleCode)
		}
		messages, err := s.messageService.GetMessageInsBySampleCode(ctx, sampleCode)
		if err != nil {
			return err
		}
		if len(messages) > 0 {
			err = s.GetCallbackHandler().ReprocessMessageIns(messages)
			if err != nil {
				return err
			}
		}
	case MessageTypeReprocessByDEAIds:
		if slice, ok := message.ReprocessId.([]interface{}); ok {
			var deaIDs []uuid.UUID
			for _, item := range slice {
				if str, ok := item.(string); ok {
					parsedUUID, err := uuid.Parse(str)
					if err != nil {
						log.Error().Err(err).Msgf("Invalid UUID in DEA ID list for message type: %s", MessageTypeReprocessByDEAIds)
						continue
					}
					deaIDs = append(deaIDs, parsedUUID)
				} else {
					log.Error().Msgf("Unexpected DEA ID type for message type: %s", MessageTypeReprocessByDEAIds)
					continue
				}
			}
			messages, err := s.messageService.GetMessageInsByDEAIDs(ctx, deaIDs)
			if err != nil {
				return err
			}
			if len(messages) > 0 {
				err = s.GetCallbackHandler().ReprocessMessageIns(messages)
				if err != nil {
					return err
				}
			}
		} else {
			return fmt.Errorf("unexpected reprocess id type for message type: %s", MessageTypeReprocessByDEAIds)
		}
	default:
		log.Warn().Interface("Received message", message).Msg("Unknown message type for Reprocess")
	}
	return nil
}

func (s *skeleton) startAnalysisRequestFetchJob(ctx context.Context) {
	go s.longPollClient.StartAnalysisRequestLongPolling(ctx)
	for {
		select {
		case analysisRequests := <-s.longPollClient.GetAnalysisRequestsChan():
			err := s.analysisService.CreateAnalysisRequests(ctx, analysisRequests)
			if err != nil {
				time.AfterFunc(time.Second*time.Duration(s.config.LongPollingRetrySeconds), func() {
					s.longPollClient.GetAnalysisRequestsChan() <- analysisRequests
				})
				continue
			}
			workItemIDs := make([]uuid.UUID, len(analysisRequests))
			for i := range analysisRequests {
				workItemIDs[i] = analysisRequests[i].WorkItemID
			}

			_ = s.cerberusClient.SyncAnalysisRequests(workItemIDs, syncTypeNewWorkItem)
		case <-ctx.Done():
			return
		}
	}
}
func (s *skeleton) startAnalysisRequestRevocationReexamineJob(ctx context.Context) {
	go s.longPollClient.StartRevokedReexaminedWorkItemIDsLongPolling(ctx)
	go func() {
		for {
			select {
			case revokedWorkItemIDs := <-s.longPollClient.GetRevokedWorkItemIDsChan():
				err := s.analysisService.RevokeAnalysisRequests(ctx, revokedWorkItemIDs)
				if err != nil {
					time.AfterFunc(time.Second*time.Duration(s.config.LongPollingRetrySeconds), func() {
						s.longPollClient.GetRevokedWorkItemIDsChan() <- revokedWorkItemIDs
					})
					continue
				}
				_ = s.cerberusClient.SyncAnalysisRequests(revokedWorkItemIDs, syncTypeRevocation)
			case <-ctx.Done():
				return
			}
		}
	}()
	for {
		select {
		case reexaminedWorkItemIDs := <-s.longPollClient.GetReexaminedWorkItemIDsChan():
			err := s.analysisService.ReexamineAnalysisRequestsBatch(ctx, reexaminedWorkItemIDs)
			if err != nil {
				time.AfterFunc(time.Second*time.Duration(s.config.LongPollingRetrySeconds), func() {
					s.longPollClient.GetReexaminedWorkItemIDsChan() <- reexaminedWorkItemIDs
				})
				continue
			}
			_ = s.cerberusClient.SyncAnalysisRequests(reexaminedWorkItemIDs, syncTypeReexamine)
		case <-ctx.Done():
			return
		}
	}
}

func (s *skeleton) GetDbConnection() (*sqlx.DB, error) {
	dbConn, err := s.postgres.GetSqlConnection()
	if err != nil {
		log.Error().Err(err).Msg("failed to get database connection")
		return nil, err
	}
	return dbConn, nil
}

func (s *skeleton) FindAnalyteMapping(instrument Instrument, isControl bool, instrumentAnalyte string) (AnalyteMapping, error) {
	return FindAnalyteMapping(instrument, isControl, instrumentAnalyte)
}
func (s *skeleton) GetAnalysisResultsBySampleCodes(ctx context.Context, sampleCodes []string) (map[string][]AnalysisResult, error) {
	return s.analysisService.GetAnalysisResultsBySampleCodes(ctx, sampleCodes, s.config.LookBackDays)
}

func NewSkeleton(ctx context.Context, serviceName, displayName string, requestedExtraValueKeys, encodings []string, reagentManufacturers []string, protocols []SupportedProtocol, postgres db.Postgres, dbConn db.DbConnection, dbSchema string, migrator migrator.SkeletonMigrator, analysisRepository AnalysisRepository, analysisService AnalysisService, instrumentService InstrumentService, consoleLogService ConsoleLogService, messageService MessageService, sortingRuleService SortingRuleService, manager Manager, cerberusClient CerberusClient, longPollClient LongPollClient, deaClient DeaClientV1, config config.Configuration) (SkeletonAPI, error) {
	skeleton := &skeleton{
		ctx:                                    ctx,
		serviceName:                            serviceName,
		displayName:                            displayName,
		extraValueKeys:                         requestedExtraValueKeys,
		encodings:                              encodings,
		reagentManufacturers:                   reagentManufacturers,
		protocols:                              protocols,
		config:                                 config,
		postgres:                               postgres,
		dbConn:                                 dbConn,
		dbSchema:                               dbSchema,
		migrator:                               migrator,
		analysisRepository:                     analysisRepository,
		analysisService:                        analysisService,
		instrumentService:                      instrumentService,
		sortingRuleService:                     sortingRuleService,
		consoleLogService:                      consoleLogService,
		messageService:                         messageService,
		manager:                                manager,
		cerberusClient:                         cerberusClient,
		longPollClient:                         longPollClient,
		deaClient:                              deaClient,
		resultsBuffer:                          make([]AnalysisResult, 0, config.ResultTransferBatchSize),
		resultBatchesChan:                      make(chan []AnalysisResult, 100),
		controlResultsBuffer:                   make([]StandaloneControlResult, 0, config.ResultTransferBatchSize),
		controlResultBatchesChan:               make(chan []StandaloneControlResult, 100),
		analysisResultIDsFromControlResult:     make(chan []uuid.UUID, 100),
		controlValidationAnalyteMappingsBuffer: make([]uuid.UUID, 0, 500),
		controlValidationAnalyteMappingBatchesChan: make(chan []uuid.UUID, 100),
		analysisResultStatusControlIdsBuffer:       make([]uuid.UUID, 0, 500),
		analysisResultStatusControlIdBatchesChan:   make(chan []uuid.UUID, 100),
	}

	return skeleton, nil
}
