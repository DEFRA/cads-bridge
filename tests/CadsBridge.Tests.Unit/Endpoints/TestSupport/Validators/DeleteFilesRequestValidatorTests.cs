using CadsBridge.Endpoints.TestSupport.Requests;
using CadsBridge.Endpoints.TestSupport.Validators;
using CadsBridge.Infrastructure.TestSupport.Constants;
using FluentValidation.TestHelper;

namespace CadsBridge.Tests.Unit.Endpoints.TestSupport.Validators;

public class DeleteFilesRequestValidatorTests
{
    private DeleteFilesRequestValidator _validator;

    public DeleteFilesRequestValidatorTests()
    {
        _validator = new DeleteFilesRequestValidator();
    }

    [Fact]
    public async Task ValidateAsync_Should_Return_No_Errors()
    {
        var validFilename = "CTSM_CADS_ETE_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv";

        var request = new DeleteFilesRequest(validFilename);

        var validationResult = await _validator.ValidateAsync(request, TestContext.Current.CancellationToken);

        Assert.True(validationResult.IsValid);
    }

    [Fact]
    public async Task ValidateAsync_Should_Return_Error_When_File_Is_Not_ETE()
    {
        var validFilename = "CTSM_CADS_BULK_00001_001_CT_LOCATIONS_2026-07-28-094638.csv";

        var request = new DeleteFilesRequest(validFilename);

        var validationResult = await _validator.TestValidateAsync(request, null, TestContext.Current.CancellationToken);

        Assert.False(validationResult.IsValid);
        validationResult.ShouldHaveValidationErrorFor(x => x.FileName)
            .WithErrorMessage(TestSupportConstants.FilenameFormatErrorMessage);
    }
}